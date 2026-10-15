package testkit

// Semantic Topic fixtures and vector seeding shared by store, core and
// surface tests. Seeds use the production embedding-text constructor and
// recorded vector writer; the caller records the current model separately.

import (
	"context"
	"fmt"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
)

const (
	TopicSemanticKeyA              = "Example QZX"
	TopicSemanticKeyB              = "Example RZX"
	TopicSemanticMeaning           = "vault reissued qzx receipt"
	TopicSemanticLexical           = TopicSemanticBoth
	TopicSemanticFirst             = "privileged"
	TopicSemanticSecond            = "takeaways"
	TopicSemanticNeither           = "quiet meadow"
	TopicSemanticBoth              = TopicSemanticFirst + " " + TopicSemanticSecond
	TopicSemanticQuery             = TopicSemanticBoth
	TopicSemanticDeepCount         = 4100
	TopicSemanticVecStatementLimit = 4096
	TopicSemanticShallowDepth      = 3
	TopicSemanticRRF               = 60
	TopicSemanticWantQueryTooLong  = "text: too long for the embedding backend; shorten the query"
)

func init() {
	AllTopicFixtureLiterals = append(AllTopicFixtureLiterals,
		TopicSemanticKeyA, TopicSemanticKeyB, TopicSemanticMeaning,
		TopicSemanticLexical, TopicSemanticFirst, TopicSemanticSecond,
		TopicSemanticNeither, TopicSemanticBoth)
}

// TopicSemanticSeeds includes a semantic-only member, lexical members holding
// either query word, and a distractor. The keys activate no fake concept.
func TopicSemanticSeeds() []TopicCoreSeed {
	return []TopicCoreSeed{
		{Key: TopicSemanticKeyA, Values: [][]byte{[]byte(TopicSemanticMeaning), []byte(TopicSemanticBoth), []byte(TopicSemanticNeither)}},
		{Key: TopicSemanticKeyB, Values: [][]byte{[]byte(TopicSemanticFirst), []byte(TopicSemanticSecond)}},
	}
}

// TopicSemanticRecordedValues is the initial recorded subset used in ranking
// and count scenarios; lexical-only members deliberately have no vector.
func TopicSemanticRecordedValues() []string {
	return []string{TopicSemanticMeaning, TopicSemanticNeither}
}

// TopicSemanticEmbedder uses the deployment's standard concept table.
func TopicSemanticEmbedder(tb testing.TB) *fake.Embedder {
	tb.Helper()
	table, err := NewFakeConceptTable()
	if err != nil {
		tb.Fatal(err)
	}
	e, err := fake.New(table)
	if err != nil {
		tb.Fatal(err)
	}
	return e
}

// SeedTopicVectors seeds existing live values. A nil choose selects all;
// returning false selects none. Keys and bytes come from the store's live
// reads, including merge placement. Number lookup uses the store's shared
// liveness and placement resolver. The returned number counts selected values.
func SeedTopicVectors(tb testing.TB, s *store.Store, owner string, e core.Embedder, choose func(key, value string) bool) int {
	tb.Helper()
	ctx := context.Background()
	state, err := s.ReadTopicEmbeddingState(ctx)
	if err != nil || state.CurrentModel == "" {
		tb.Fatalf("seed Topic vectors: current model missing: %v", err)
	}
	list, err := s.ReadTopicList(ctx, store.TopicListQuery{Owner: owner, Limit: int64(^uint64(0) >> 1)})
	if err != nil {
		tb.Fatal(err)
	}
	count := 0
	vectors := map[int64][]float32{}
	var numbers []int64
	for _, topic := range list.Topics {
		page, err := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: owner, FoldedKey: topic.FoldedKey, AfterPosition: -1, Limit: int64(^uint64(0) >> 1)})
		if err != nil {
			tb.Fatal(err)
		}
		keys := append([]string{page.DisplayKey}, page.Aliases...)
		for _, value := range page.Values {
			if choose != nil && !choose(page.DisplayKey, string(value.Bytes)) {
				continue
			}
			number, err := s.TestOnlyResolveTopicValueNumber(ctx, owner, page.TopicNumber, value.Position, value.Bytes)
			if err != nil {
				tb.Fatal(err)
			}
			vector, err := e.EmbedOne(core.WithNoTruncation(ctx), core.TopicEmbeddingText(keys, string(value.Bytes)))
			if err != nil {
				tb.Fatal(err)
			}
			vectors[number] = vector
			numbers = append(numbers, number)
			count++
		}
	}
	_, err = s.TestOnlySeedTopicVectors(ctx, store.TopicVectorSeed{Owner: owner, Model: state.CurrentModel, ValueNumbers: numbers, Vector: func(n int64) []float32 { return vectors[n] }})
	if err != nil {
		tb.Fatal(err)
	}
	return count
}

// SeedTopicVectorsStateDir seeds a running deployment's recorded model. Open
// installs busy_timeout before any database access, as every store writer does.
func SeedTopicVectorsStateDir(tb testing.TB, stateDir, owner string, e core.Embedder, choose func(key, value string) bool) int {
	tb.Helper()
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	RecordTopicTx(tb, s)
	return SeedTopicVectors(tb, s, owner, e, choose)
}

// TopicSemanticBulkValues supplies distinct near-query values just beyond the
// inline purge boundary, without expanding surface tests to store-scale data.
func TopicSemanticBulkValues(n int) [][]byte {
	out := make([][]byte, n)
	for i := range out {
		out[i] = []byte(fmt.Sprintf("%s %06d", TopicSemanticMeaning, i))
	}
	return out
}
