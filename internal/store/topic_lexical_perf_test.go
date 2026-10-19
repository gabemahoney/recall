package store_test

// Opt-in, store-only b.62o timings. This mirrors the lexical workload in
// TestTopicsPerf_SR161 without building release tests or contacting sidecars.
// The release fixture helpers are themselves release-tagged, so the small
// deterministic text/alias builder is reproduced here. This measures the
// lexical store call, including hybrid's any-word leg, not end-to-end hybrid.

import (
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

// Run serially on an idle host, with identical commands on both revisions:
//
//	RECALL_TOPIC_LEXICAL_PERF=release-shape go test ./internal/store \
//	  -run '^TestTopicLexicalLocalPerf$' -count=1 -v -timeout=15m
//
// RECALL_TOPIC_LEXICAL_PERF=single-topic selects the same 25,000 values in
// one Topic to expose the broad-scope tradeoff. Neither arm asserts latency;
// SR-16.1's 200 ms lexical target remains the release gate's responsibility.
func TestTopicLexicalLocalPerf(t *testing.T) {
	shape := os.Getenv("RECALL_TOPIC_LEXICAL_PERF")
	if shape == "" {
		t.Skip("b.62o local timing check; opt in with RECALL_TOPIC_LEXICAL_PERF=release-shape or single-topic")
	}
	if shape != "release-shape" && shape != "single-topic" {
		t.Fatalf("unknown b.62o timing fixture %q", shape)
	}
	const samples = 100
	const seed = 20261016 // testkit.TopicPerfSeed (release-only)
	const query = "The team reviewed clear observations and prepared a report"
	const valueBytes = 1024 // testkit.TopicReleaseValueBytes (release-only)
	topics := int(testkit.TopicsConfigDefaultMaxTopics)
	values := int(testkit.TopicsConfigDefaultMaxValues)
	if shape == "single-topic" {
		topics = 1
	}
	s := tpOpen(t)
	var target store.TopicSeedKey
	for topic := range topics {
		key := fmt.Sprintf("Example research notes %02d", topic)
		keys := []store.TopicSeedKey{tlxFold(key)}
		for alias := range 2 {
			keys = append(keys, tlxFold(fmt.Sprintf("Example research reference %03d section %d", topic, alias)))
		}
		if topic == 0 {
			target = keys[0]
		}
		seedValues := make([]store.TopicSeedValue, values/topics)
		for i := range seedValues {
			n := seed%1000000 + topic*len(seedValues) + i
			prefix := fmt.Sprintf("Example note number %06d. The team recorded observations, reviewed the evidence and prepared a clear report for the next meeting.", n)
			const sentence = " The team reviewed clear notes."
			text := prefix + strings.Repeat(sentence, (valueBytes-len(prefix))/len(sentence))
			seedValues[i] = store.TopicSeedValue{Bytes: []byte(text)}
		}
		if _, err := s.TestOnlySeedTopicValues(t.Context(), store.TopicSeed{Owner: tpOwnerA, Keys: keys, Values: seedValues}); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("b.62o fixture=%s owners=1 topics=%d values=%d query=%q seed=%d; no workers, vectors, or sidecars", shape, topics, values, query, seed)
	for _, tc := range []struct {
		name string
		all  bool
		any  bool
	}{
		{"within-topic/lexical-all-words", false, false},
		{"within-topic/hybrid-any-word-leg", false, true},
		{"across-topics/lexical-all-words", true, false},
		{"across-topics/hybrid-any-word-leg", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := store.TopicLexicalQuery{Owner: tpOwnerA, FoldedKey: target.Folded, Text: query,
				AllTopics: tc.all, Any: tc.any, Depth: core.DefaultK + 1, Take: core.DefaultK + 1}
			// Warm the same query before collecting 100 nearest-rank samples.
			want := tlxHits(tlxRead(t, s, q))
			if len(want) != int(q.Take) {
				t.Fatalf("fixture returned %d hits, want %d", len(want), q.Take)
			}
			durations := make([]time.Duration, samples)
			for i := range durations {
				start := time.Now()
				page, err := s.ReadTopicLexical(t.Context(), q)
				durations[i] = time.Since(start)
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(tlxHits(page), want) {
					t.Fatal("unchanged timing fixture returned different ranked results")
				}
			}
			slices.Sort(durations)
			p95 := durations[int(math.Ceil(0.95*float64(samples)))-1]
			t.Logf("b.62o fixture=%s operation=%s samples=%d p50=%s p95=%s max=%s lexical-within-release-target=200ms (observational)",
				shape, tc.name, samples, durations[samples/2-1], p95, durations[samples-1])
		})
	}
}
