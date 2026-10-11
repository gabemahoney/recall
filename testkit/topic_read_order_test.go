package testkit

import (
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/ident"
	"github.com/gabemahoney/recall/internal/topickey"
)

// Tests: the read-order key set and the owner-identity builder
// (topics_fixture.go), t3.f43.m5.gw.d9.

func TestTopicReadOrderKeys_FoldedOrderDiffersFromWrittenOrder(t *testing.T) {
	folded := make([]string, len(TopicReadOrderKeys))
	written := make([]string, len(TopicReadOrderKeys))
	for i, k := range TopicReadOrderKeys {
		folded[i], written[i] = k.Folded, k.Written
	}
	if !sort.StringsAreSorted(folded) {
		t.Errorf("folded forms %q are not in ascending bytewise order", folded)
	}
	if sort.StringsAreSorted(written) {
		t.Errorf("written forms %q are already in bytewise order: the set does not separate the two orders", written)
	}
	if !slices.Equal(TopicReadOrderKeyWritten(), written) {
		t.Errorf("TopicReadOrderKeyWritten = %q, want %q", TopicReadOrderKeyWritten(), written)
	}
	var multiByte bool
	for _, k := range TopicReadOrderKeys {
		multiByte = multiByte || len(k.Folded) > len([]rune(k.Folded))
	}
	if !multiByte {
		t.Error("no key holds a multi-byte character")
	}
}

// The hand-worked folded forms agree with the key pipeline: a cross-check
// of the fixture, never its source.
func TestTopicReadOrderKeys_AgreeWithKeyPipeline(t *testing.T) {
	for _, k := range TopicReadOrderKeys {
		got, err := topickey.Parse(topickey.ParamKey, k.Written)
		if err != nil {
			t.Fatalf("key %q refused: %v", k.Written, err)
		}
		if got.Written != k.Written || got.Folded != k.Folded {
			t.Errorf("key %q: pipeline written %q folded %q, fixture folded %q", k.Written, got.Written, got.Folded, k.Folded)
		}
		if upper, _ := topickey.Parse(topickey.ParamKey, strings.ToUpper(k.Written)); upper.Folded != k.Folded {
			t.Errorf("upper-cased %q folds to %q, want %q", k.Written, upper.Folded, k.Folded)
		}
	}
}

func TestTopicOwnerIdentities_AreWellFormedDistinctAndBytewiseOrdered(t *testing.T) {
	const n = 25
	got := TopicOwnerIdentities(n)
	if len(got) != n {
		t.Fatalf("got %d identities, want %d", len(got), n)
	}
	if !sort.StringsAreSorted(got) {
		t.Errorf("identities %q are not in ascending bytewise order", got)
	}
	instances := map[string]bool{}
	for i, id := range got {
		ref, err := ident.ParsePosterID(id)
		if err != nil {
			t.Fatalf("identity %q is malformed: %v", id, err)
		}
		instances[ref.Instance] = true
		if i > 0 && got[i-1] == id {
			t.Errorf("identity %q repeats", id)
		}
	}
	if len(instances) != 2 {
		t.Errorf("identities span %d instances, want 2", len(instances))
	}
	var indexOrder []string
	for i := range n {
		indexOrder = append(indexOrder, TopicOwnerIdentityOf(i))
	}
	if slices.Equal(indexOrder, got) {
		t.Error("bytewise order equals index order: the suffixes do not separate bytewise from numeric order")
	}
	if !slices.Equal(TopicOwnerIdentities(2), []string{TopicOwnerIdentityOf(1), TopicOwnerIdentityOf(0)}) {
		t.Errorf("the second instance does not sort before the first: %q", TopicOwnerIdentities(2))
	}
}
