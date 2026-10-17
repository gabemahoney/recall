package testkit

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
)

func TestTopicAwaitingSeedAcrossCLIBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name          string
		valueBytes, n int
	}{
		{"bytes", int(TopicsConfigDefaults().MaxValueBytes), core.TopicPerCallLimit/int(TopicsConfigDefaults().MaxValueBytes) + 1},
		{"items", 4 * TopicStoreValueMinSize, core.TopicPerCallItemLimit + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The ordinary status harness uses the fake embedder and pinned sidecars.
			// Starting and stopping it records a real startup model before core adds.
			d := StartStatusDeployment(t, MatrixOptions{})
			model := TopicCurrentModel(t, d.StateDir)
			d.Stop(t)
			ctx, cancel := context.WithTimeout(context.Background(), ProbeBackstopTimeout)
			defer cancel()
			valueBytes, n := tc.valueBytes, tc.n
			seed := TopicAwaitingSeed{Owner: RosterBotFresh.Poster, Key: "Example boundary research", Alias: "Example boundary evidence"}
			total := 0
			for i := 0; i < n; i++ {
				prefix := fmt.Sprintf("Example observation %06d. ", i)
				// Non-ASCII makes a rune-count budget demonstrably insufficient.
				v := prefix + strings.Repeat("é", (valueBytes-len(prefix))/len("é"))
				v += strings.Repeat("x", valueBytes-len(v))
				seed.Values = append(seed.Values, v)
				total += len(v)
			}
			wantRefusal := core.TopicValuesOverCallLimitError(int64(total))
			if tc.name == "items" {
				wantRefusal = core.TopicValuesOverItemLimitError(int64(n))
			}
			bad, err := RunCLITopic(ctx, d.CLI, TopicRequest{Op: TopicOpAdd, Owner: TopicOwnerArg(seed.Owner), Key: TopicKeyArg(seed.Key), Input: TopicInput{Mode: TopicInputStdin, Items: seed.Values}}, d.Admin())
			if err != nil || !bad.Rejected() || !strings.Contains(bad.ErrorText, wantRefusal.Error()) {
				t.Fatalf("premise: unsplit stdin add should exceed core byte limit: err=%v result=%+v", err, bad)
			}
			other := TopicAwaitingSeed{Owner: RosterGrantStale.Poster, Key: "Example second research", Alias: "Example second evidence", Values: []string{"Example second observation."}}
			if err := SeedTopicAwaiting(t, ctx, d.CLI, d.Admin(), model, []TopicAwaitingSeed{seed, other}); err != nil {
				t.Fatal(err)
			}
			counts := TopicEmbeddingCounts(t, d.StateDir)
			if counts.AwaitingReembed != int64(n+len(other.Values)) || counts.Pending != 0 || counts.Failed != 0 {
				t.Fatalf("before restart: %+v", counts)
			}
			for _, want := range []TopicAwaitingSeed{seed, other} {
				r, err := RunCLITopic(ctx, d.CLI, TopicRequest{Op: TopicOpGet, Owner: TopicOwnerArg(want.Owner), Key: TopicKeyArg(want.Key), K: TopicKArg(core.MaxK), MaxTotal: TopicMaxTotalArg(core.MaxK)}, d.Admin())
				if err != nil || r.Rejected() || r.Get == nil || len(r.Get.Results) != len(want.Values) {
					t.Fatalf("seeded get: %v %+v", err, r)
				}
				for i, value := range r.Get.Results {
					if value.Value != want.Values[i] {
						t.Fatalf("value %d changed across byte boundary", i)
					}
				}
			}
			// Observe stale current-model vectors, not merely pending values.
			s, err := store.OpenReadOnly(d.StateDir)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			state, err := s.ReadTopicEmbeddingState(ctx)
			if err != nil || state.CurrentModel != model {
				t.Fatalf("model changed: %+v %v", state, err)
			}

		})
	}
}
