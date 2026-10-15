package testkit

// Small model-bookkeeping fixtures: one live value with recorded and older
// model vectors. Model lifecycle tests share these rows without embedding text.

import (
	"context"
	"testing"

	"github.com/gabemahoney/recall/internal/store"
)

const (
	TopicModelDeletionProgress int64 = 7
	TopicModelStaleProgress    int64 = 11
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
