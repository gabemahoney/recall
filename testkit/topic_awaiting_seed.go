package testkit

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
)

// TopicAwaitingSeed describes a stopped-serve population. The release wrapper
// supplies its full scale; focused fake-backed tests exercise the same CLI path.
type TopicAwaitingSeed struct {
	Owner, Key, Alias string
	Values            []string
}

// SeedTopicAwaiting adds every value before seeding vectors, then changes the
// keys through real CLI/core alias writes. Stdin batches respect both the raw
// UTF-8 byte limit and supplied-item limit, preserving the full population.
// No resident worker may be running.
func SeedTopicAwaiting(tb testing.TB, ctx context.Context, h *ServeHarness, admin SurfaceCaller, model string, seeds []TopicAwaitingSeed) error {
	tb.Helper()
	s, err := store.Open(h.StateDir)
	if err != nil {
		return err
	}
	defer s.Close()
	RecordTopicTx(tb, s)
	state, err := s.ReadTopicEmbeddingState(ctx)
	if err != nil || model == "" || state.CurrentModel != model {
		return fmt.Errorf("awaiting seed requires recorded resolved model: %+v, %v", state, err)
	}
	for _, seed := range seeds {
		for start := 0; start < len(seed.Values); {
			end, bytes := start, 0
			for end < len(seed.Values) && end-start < core.TopicPerCallItemLimit && len(seed.Values[end]) <= core.TopicPerCallLimit-bytes {
				bytes += len(seed.Values[end])
				end++
			}
			if end == start {
				return fmt.Errorf("awaiting seed value exceeds core per-call byte limit")
			}
			req := TopicRequest{Op: TopicOpAdd, Owner: TopicOwnerArg(seed.Owner), Key: TopicKeyArg(seed.Key), Input: TopicInput{Mode: TopicInputStdin, Items: seed.Values[start:end]}}
			out, err := RunCLITopic(ctx, h, req, admin)
			if err != nil || out.Rejected() || out.Add == nil || len(out.Add.Outcomes) != end-start {
				return fmt.Errorf("awaiting core add [%d:%d] (%d bytes): %v %+v", start, end, bytes, err, out)
			}
			start = end
		}
	}
	vector := make([]float32, store.EmbeddingDim)
	vector[0] = 1
	for _, seed := range seeds {
		key, err := topickey.Parse("key", seed.Key)
		if err != nil {
			return err
		}
		page, err := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: seed.Owner, FoldedKey: key.Folded, AfterPosition: -1, Limit: int64(len(seed.Values) + 1)})
		if err != nil || len(page.Values) != len(seed.Values) {
			return fmt.Errorf("awaiting values: count=%d want=%d err=%v", len(page.Values), len(seed.Values), err)
		}
		numbers := make([]int64, len(page.Values))
		for j, value := range page.Values {
			numbers[j], err = s.TestOnlyResolveTopicValueNumber(ctx, seed.Owner, page.TopicNumber, value.Position, value.Bytes)
			if err != nil {
				return err
			}
		}
		if _, err := s.TestOnlySeedTopicVectors(ctx, store.TopicVectorSeed{Owner: seed.Owner, Model: model, ValueNumbers: numbers, Vector: func(int64) []float32 { return vector }}); err != nil {
			return err
		}
	}
	for _, seed := range seeds {
		req := TopicRequest{Op: TopicOpAliasAdd, Owner: TopicOwnerArg(seed.Owner), Key: TopicKeyArg(seed.Key), Aliases: []string{seed.Alias}}
		out, err := RunCLITopic(ctx, h, req, admin)
		if err != nil || out.Rejected() || out.AliasAdd == nil || !slices.Equal(out.AliasAdd.Outcomes, []string{core.TopicOutcomeSet}) {
			return fmt.Errorf("awaiting alias add: %v %+v", err, out)
		}
	}
	return nil
}
