package testkit

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
)

var scoreTwinSequence atomic.Int64

// TopicScoreTwin creates the same ordered, written keys and values as source
// under a fresh placeholder owner through admin, and compares settled semantic
// scores through both surfaces. Each owner must contain only these values at key.
// The returned maps are keyed by exact value bytes, so result order is irrelevant.
func TopicScoreTwin(tb testing.TB, h *ServeHarness, admin SurfaceCaller, sourceOwner string, keys, values []string, query string) (map[string]float64, map[string]float64) {
	tb.Helper()
	if len(keys) == 0 {
		tb.Fatal("score twin needs keys")
	}
	twinOwner := TopicOwnerIdentityOf(int(TopicStoreClockBase.Unix()) + int(scoreTwinSequence.Add(1)))
	call := func(req TopicRequest) TopicResult {
		ctx, cancel := context.WithTimeout(context.Background(), ProbeBackstopTimeout)
		defer cancel()
		if req.Op != TopicOpSearch {
			r, err := RunCLITopic(ctx, h, req, admin)
			if err != nil {
				tb.Fatal(err)
			}
			if r.Rejected() {
				tb.Fatal(r.ErrorText)
			}
			return r
		}
		results, err := RunTopic(ctx, h, req, admin)
		if err != nil {
			tb.Fatal(err)
		}
		if err := CheckTopicEquivalence(results); err != nil {
			tb.Fatal(err)
		}
		got := results[StatusSurfaceCLI]
		if got.Rejected() {
			tb.Fatalf("score twin %s: %s", req.Op, got.ErrorText)
		}
		return got
	}
	call(TopicRequest{Op: TopicOpAdd, Owner: TopicOwnerArg(twinOwner), Key: TopicKeyArg(keys[0]), Values: values})
	if len(keys) > 1 {
		call(TopicRequest{Op: TopicOpAliasAdd, Owner: TopicOwnerArg(twinOwner), Key: TopicKeyArg(keys[0]), Aliases: keys[1:]})
	}
	WaitTopicEmbedded(tb, h.StateDir)
	WaitTopicAwaitingDrained(tb, h, admin)
	scores := func(owner string) map[string]float64 {
		r := call(TopicRequest{Op: TopicOpSearch, Owner: TopicOwnerArg(owner), Key: TopicKeyArg(keys[0]), Text: TopicTextArg(query), Mode: TopicModeArg(core.TopicSearchModeSemantic), K: TopicKArg(int64(len(values)))})
		if r.Search.NotYetSearchable == nil || *r.Search.NotYetSearchable != 0 || len(r.Search.Results) != len(values) {
			tb.Fatalf("score twin search incomplete: %+v", r.Search)
		}
		out := make(map[string]float64, len(values))
		for _, row := range r.Search.Results {
			if _, exists := out[row.Value]; exists {
				tb.Fatal("score twin duplicate value")
			}
			out[row.Value] = row.Score
		}
		for _, v := range values {
			if _, ok := out[v]; !ok {
				tb.Fatal(fmt.Sprintf("score twin missing value among %d results", len(out)))
			}
		}
		return out
	}
	return scores(sourceOwner), scores(twinOwner)
}
