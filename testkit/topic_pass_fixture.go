package testkit

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/store"
)

// TopicPassServedValuesPerOwner retains the multibatch served workload for
// each of two owners; deletion uses a smaller per-batch vector allowance.
const TopicPassServedValuesPerOwner = 12 * store.TopicVectorCap

// TopicPassServedUpgradeWait allows production-spaced re-embedding, vector
// passes and the phase checker to finish. It is a wall-clock backstop, never a
// timing assertion.
const TopicPassServedUpgradeWait = 3 * time.Minute

// SeedTopicPassUpgrade seeds recorded model-A vectors for two owners before
// serve starts. The normal embedding-text helper produces each vector, using
// the same model basis the upgrade subprocess uses.
func SeedTopicPassUpgrade(tb testing.TB, stateDir string) int64 {
	tb.Helper()
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	RecordTopicTx(tb, s)
	ctx := context.Background()
	if err := s.RecordTopicModelAtNormalStart(ctx, UpgradeFakeModelIDAlpha); err != nil {
		tb.Fatal(err)
	}
	ct, err := NewFakeConceptTable()
	if err != nil {
		tb.Fatal(err)
	}
	e, err := NewUpgradeFakeEmbedder(UpgradeFakeModelIDAlpha, ct)
	if err != nil {
		tb.Fatal(err)
	}
	var total int64
	for _, owner := range []string{JSONLPosterID(JSONLBotOne), JSONLPosterID(JSONLBotTwo)} {
		in := store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{TopicStoreKeys[0]}}
		for _, value := range TopicSemanticBulkValues(TopicPassServedValuesPerOwner) {
			in.Values = append(in.Values, store.TopicSeedValue{Bytes: value})
		}
		if _, err := s.TestOnlySeedTopicValues(ctx, in); err != nil {
			tb.Fatal(err)
		}
		total += int64(SeedTopicVectors(tb, s, owner, e, nil))
	}
	return total
}

// TopicPassGuardRows bracket unfinished rows with recorded current vectors.
const TopicPassGuardRows = 2

// TopicPassRecordCases share one retained-vector population and exercise both
// record positions and both first-outcome rules without repeated model setup.
var TopicPassRecordCases = []struct {
	Name   string
	Late   bool
	Failed bool
}{
	{Name: "early nonfailed"},
	{Name: "late failed", Late: true, Failed: true},
	{Name: "early failed", Failed: true},
	{Name: "late nonfailed", Late: true},
}

// TopicPassRetainedModels leaves one more obsolete vector than a batch may
// remove, plus the protected current vector.
func TopicPassRetainedModels() []string {
	return TopicPassModels(store.TopicVectorCap + 2)
}

// TopicPassModels supplies distinct placeholder models for retained-vector
// boundary tests; each model can be reached by the normal model transition.
func TopicPassModels(count int) []string {
	models := make([]string, count)
	for i := range models {
		models[i] = fmt.Sprintf("recall-fake-pass-model-%04d", i)
	}
	return models
}
