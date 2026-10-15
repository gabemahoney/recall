package testkit

import (
	"fmt"

	"github.com/gabemahoney/recall/internal/store"
)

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
