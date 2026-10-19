package store_test

// Opt-in, store-only b.62o/b.ctw timings. This mirrors the lexical workload in
// TestTopicsPerf_SR161 without building release tests or contacting sidecars.
// The release fixture helpers are themselves release-tagged, so the small
// deterministic text/alias builder is reproduced here. This measures the
// lexical store call and both store hybrid legs; no RPC or real inference.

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
// one Topic to expose the broad-scope tradeoff. release-shape uses all seven
// gate owners and seeded fake vectors, and fails above the unchanged 200 ms
// lexical or 1 s hybrid target. single-topic is a diagnostic shape. These
// store-only checks do not establish end-to-end release-gate compliance.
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
	owners := []string{tpOwnerA}
	if shape == "release-shape" {
		owners = make([]string, 7) // testkit.TopicReleaseOwnerCount (release-only)
		for i := range owners {
			owners[i] = testkit.JSONLPosterID(fmt.Sprintf("U0EXAMPLE%02d", i+1))
		}
	}
	embedder := testkit.TopicSemanticEmbedder(t)
	probe, err := embedder.Probe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RecordTopicModelAtNormalStart(t.Context(), probe.ModelID); err != nil {
		t.Fatal(err)
	}
	for ownerIndex, owner := range owners {
		for topic := range topics {
			key := fmt.Sprintf("Example research notes %02d", topic)
			keys := []store.TopicSeedKey{tlxFold(key)}
			for alias := range 2 {
				keys = append(keys, tlxFold(fmt.Sprintf("Example research reference %03d section %d", topic, alias)))
			}
			seedValues := make([]store.TopicSeedValue, values/topics)
			for i := range seedValues {
				n := seed%1000000 + (ownerIndex*topics+topic)*len(seedValues) + i
				prefix := fmt.Sprintf("Example note number %06d. The team recorded observations, reviewed the evidence and prepared a clear report for the next meeting.", n)
				const sentence = " The team reviewed clear notes."
				text := prefix + strings.Repeat(sentence, (valueBytes-len(prefix))/len(sentence))
				seedValues[i] = store.TopicSeedValue{Bytes: []byte(text)}
			}
			if _, err := s.TestOnlySeedTopicValues(t.Context(), store.TopicSeed{Owner: owner, Keys: keys, Values: seedValues}); err != nil {
				t.Fatal(err)
			}
		}

		if got := testkit.SeedTopicVectors(t, s, owner, embedder, nil); got != values {
			t.Fatalf("owner %d vectors=%d want=%d", ownerIndex, got, values)
		}
		t.Logf("seeded owner=%d topics=%d values/vectors=%d", ownerIndex, topics, values)
	}
	target := tlxFold("Example research notes 00")
	vector, err := embedder.EmbedOne(core.WithNoTruncation(t.Context()), query)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("b.ctw fixture=%s owners=%d topics/owner=%d values/owner=%d total-values/vectors=%d query=%q seed=%d fake-model=%s; gate-identical keys/aliases/value bytes, rotate owners; no workers, RPC or real inference", shape, len(owners), topics, values, len(owners)*values, query, seed, probe.ModelID)
	for _, tc := range []struct {
		name             string
		all, any, hybrid bool
	}{
		{"within-topic/lexical-all-words", false, false, false},
		{"across-topics/lexical-all-words", true, false, false},
		{"across-topics/hybrid-any-word-leg", true, true, false},
		{"within-topic/hybrid-both-legs", false, true, true},
		{"across-topics/hybrid-both-legs", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			read := func(owner string) (store.TopicLexicalPage, error) {
				q := store.TopicLexicalQuery{Owner: owner, FoldedKey: target.Folded, Text: query,
					AllTopics: tc.all, Any: tc.any, Depth: core.DefaultK + 1, Take: core.DefaultK + 1}
				if !tc.hybrid {
					return s.ReadTopicLexical(t.Context(), q)
				}
				p, err := s.ReadTopicKNN(t.Context(), store.TopicKNNQuery{TopicLexicalQuery: q, Vector: vector, Hybrid: true})
				if err == nil && (p.NotYetSearchable != 0 || len(p.LexicalHits) != int(q.Take)) {
					t.Fatalf("hybrid missing-vector count=%d lexical hits=%d", p.NotYetSearchable, len(p.LexicalHits))
				}
				return p.TopicLexicalPage, err
			}
			wants := make([]store.TopicLexicalPage, len(owners))
			for i, owner := range owners {
				wants[i], err = read(owner)
				if err != nil {
					t.Fatal(err)
				}
				if len(wants[i].Hits) != core.DefaultK+1 {
					t.Fatalf("owner %d warm-up hits=%d", i, len(wants[i].Hits))
				}
			}
			durations := make([]time.Duration, samples)
			for i := range durations {
				owner := i % len(owners)
				start := time.Now()
				page, err := read(owners[owner])
				durations[i] = time.Since(start)
				if err != nil {
					t.Fatal(err)
				}
				tlxEqualBits(t, page, wants[owner])
			}
			slices.Sort(durations)
			p95 := durations[int(math.Ceil(0.95*float64(samples)))-1]
			target := 200 * time.Millisecond
			if tc.hybrid {
				target = time.Second
			}
			t.Logf("b.ctw fixture=%s operation=%s samples=%d p50=%s p95=%s max=%s target=%s (store-only)", shape, tc.name, samples, durations[samples/2-1], p95, durations[samples-1], target)
			if shape == "release-shape" && p95 > target {
				t.Errorf("b.ctw %s p95=%s exceeds target=%s", tc.name, p95, target)
			}
		})
	}
}
