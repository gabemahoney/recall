package testkit

// Small model-bookkeeping fixtures: one live value with recorded and older
// model vectors. Model lifecycle tests share these rows without embedding text.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
)

const (
	TopicModelDeletionProgress   int64 = 7
	TopicModelStaleProgress      int64 = 11
	TopicUpgradeValueCount             = 3
	TopicUpgradeNotYetSearchable       = TopicUpgradeValueCount - 1
)

// SeedTopicModelData seeds both named model vectors and the associated value
// and lexical documents. It leaves embedding-model state to the caller.
func SeedTopicModelData(tb testing.TB, s *store.Store) {
	tb.Helper()
	ctx := context.Background()
	owner := JSONLPosterID(JSONLBotOne)
	seed, err := s.TestOnlySeedTopicValues(ctx, store.TopicSeed{
		Owner: owner, Keys: []store.TopicSeedKey{TopicStoreKeys[0]},
		Values: []store.TopicSeedValue{{Bytes: []byte(TopicSemanticMeaning)}},
	})
	if err != nil {
		tb.Fatal(err)
	}
	for _, model := range []string{UpgradeFakeModelIDAlpha, UpgradeFakeModelIDBeta} {
		in := store.TopicVectorSeed{
			Owner: owner, Model: model, ValueNumbers: seed.ValueNumbers,
			Vector: func(n int64) []float32 { return TopicStoreVector(int(n)) },
		}
		write := s.TestOnlySeedUnrecordedTopicVectors
		if model == UpgradeFakeModelIDAlpha {
			write = s.TestOnlySeedTopicVectors
		}
		if _, err := write(ctx, in); err != nil {
			tb.Fatal(err)
		}
	}
}

// SeedTopicUpgradeRanking leaves one incoming-model candidate, one old-model
// lexical candidate and one nearer, unrecorded old-model vector. All three
// share a Topic, keeping upgrade acceptance independent of corpus scale.
func SeedTopicUpgradeRanking(tb testing.TB, stateDir, owner string) {
	tb.Helper()
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	RecordTopicTx(tb, s)
	ctx := context.Background()
	values := []string{TopicSemanticMeaning, TopicSemanticBoth, TopicSemanticNeither}
	key, err := topickey.Parse("key", TopicSemanticKeyA)
	if err != nil {
		tb.Fatal(err)
	}
	seed, err := s.TestOnlySeedTopicValues(ctx, store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{{Written: TopicSemanticKeyA, Folded: key.Folded}}, Values: []store.TopicSeedValue{{Bytes: []byte(values[0])}, {Bytes: []byte(values[1])}, {Bytes: []byte(values[2])}}})
	if err != nil {
		tb.Fatal(err)
	}
	ct, err := NewFakeConceptTable()
	if err != nil {
		tb.Fatal(err)
	}
	for _, model := range []string{UpgradeFakeModelIDAlpha, UpgradeFakeModelIDBeta} {
		e, err := NewUpgradeFakeEmbedder(model, ct)
		if err != nil {
			tb.Fatal(err)
		}
		vectors := map[int64][]float32{}
		for i, n := range seed.ValueNumbers {
			text := core.TopicEmbeddingText([]string{TopicSemanticKeyA}, values[i])
			if i == len(values)-1 {
				text = TopicSemanticQuery
			}
			vector, err := e.EmbedOne(core.WithNoTruncation(ctx), text)
			if err != nil {
				tb.Fatal(err)
			}
			vectors[n] = vector
		}
		in := store.TopicVectorSeed{Owner: owner, Model: model, ValueNumbers: seed.ValueNumbers[:1], Vector: func(n int64) []float32 { return vectors[n] }}
		if model == UpgradeFakeModelIDAlpha {
			in.ValueNumbers = seed.ValueNumbers[:2]
			if _, err := s.TestOnlySeedTopicVectors(ctx, in); err != nil {
				tb.Fatal(err)
			}
			in.ValueNumbers = seed.ValueNumbers[2:]
			if _, err := s.TestOnlySeedUnrecordedTopicVectors(ctx, in); err != nil {
				tb.Fatal(err)
			}
		} else if _, err := s.TestOnlySeedTopicVectors(ctx, in); err != nil {
			tb.Fatal(err)
		}
	}
}

// TopicUpgradeMessageCount counts only the immutable message fixture. Topic
// values must never enter EnterUpgradeMode's total or its reason text.
func TopicUpgradeMessageCount(tb testing.TB, stateDir string) int {
	tb.Helper()
	s, err := store.OpenReadOnly(stateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	var n int
	if err := s.DB().QueryRow(`SELECT (SELECT count(*) FROM items) + (SELECT count(*) FROM chunks)`).Scan(&n); err != nil {
		tb.Fatal(err)
	}
	return n
}
