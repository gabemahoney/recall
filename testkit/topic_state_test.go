package testkit

// Scope: Topic pass wait diagnostics and backstops. Cursor history must expose
// movement, stalls and reset positions as values rather than pointer addresses.

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gabemahoney/recall/internal/store"
)

// Intercept only the expected helper fatal; all other testing.TB behavior is
// delegated to the real test so an unexpected failure still fails the test.
type topicWaitFatal string

type topicWaitReporter struct{ testing.TB }

func (r topicWaitReporter) Fatalf(format string, args ...any) {
	panic(topicWaitFatal(fmt.Sprintf(format, args...)))
}

func TestWaitTopicEmbeddingState_TimeoutDiagnostic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		s, err := store.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		RecordTopicTx(t, s)
		ctx := context.Background()
		state := store.TopicEmbeddingState{
			CurrentModel: UpgradeFakeModelIDBeta, Phase: store.TopicPhaseSteady,
			ModelList: []string{UpgradeFakeModelIDAlpha}, StaleVectorModel: UpgradeFakeModelIDBeta,
			DeletionPassProgress: new(TopicModelDeletionProgress), StalePassProgress: new(TopicModelStaleProgress),
		}
		if _, err := s.TestOnlySeedTopicEmbeddingState(ctx, state); err != nil {
			t.Fatal(err)
		}
		var diagnostic string
		func() {
			defer func() {
				switch failure := recover().(type) {
				case topicWaitFatal:
					diagnostic = string(failure)
				case nil:
					t.Fatal("wait did not report its timeout")
				default:
					panic(failure)
				}
			}()
			WaitTopicEmbeddingState(topicWaitReporter{t}, dir, "unfinished stale pass", func(last store.TopicEmbeddingState) bool {
				// Advance virtual time between observations. Real store completion
				// clears deletion's cursor while the independent stale pass stays.
				<-time.After(10 * time.Second)
				if len(last.ModelList) != 0 {
					if b, err := s.RunTopicVectorDeletionBatch(ctx); err != nil || !b.Ended {
						t.Fatalf("finish deletion: batch=%+v error=%v", b, err)
					}
				}
				return false
			})
		}()
		for _, want := range []string{
			"unfinished stale pass", "elapsed=",
			fmt.Sprintf("deletion_row=%d stale_row=%d", TopicModelDeletionProgress, TopicModelStaleProgress),
			fmt.Sprintf("deletion_row=NULL stale_row=%d", TopicModelStaleProgress),
		} {
			if !strings.Contains(diagnostic, want) {
				t.Errorf("timeout diagnostic missing %q: %s", want, diagnostic)
			}
		}
		if strings.Contains(diagnostic, "0x") {
			t.Fatalf("timeout diagnostic printed pointer addresses: %s", diagnostic)
		}
	})
}

func TestWaitTopicPassesDone_AllPassesAfterGenericDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		s, err := store.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		RecordTopicTx(t, s)
		ctx := context.Background()
		state := store.TopicEmbeddingState{
			CurrentModel: UpgradeFakeModelIDBeta, Phase: store.TopicPhaseSteady, PhaseNumber: 2,
			ModelList: []string{UpgradeFakeModelIDAlpha}, StaleVectorModel: UpgradeFakeModelIDBeta,
			DeletionPassProgress: new(TopicModelDeletionProgress), StalePassProgress: new(TopicModelStaleProgress),
		}
		if _, err := s.TestOnlySeedTopicEmbeddingState(ctx, state); err != nil {
			t.Fatal(err)
		}
		work, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		defer func() {
			cancel()
			<-done
		}()
		go func() {
			defer close(done)
			// This is a test of the wait's budget, using virtual time. Empty
			// data lets real store batches finish each pass independently.
			select {
			case <-time.After(TopicPauseWaitDeadline + time.Second):
			case <-work.Done():
				return
			}
			if b, err := s.RunTopicVectorDeletionBatch(work); err != nil || !b.Ended {
				t.Errorf("finish deletion: batch=%+v error=%v", b, err)
				return
			}
			select {
			case <-time.After(time.Second):
			case <-work.Done():
				return
			}
			if b, err := s.RunTopicStaleVectorBatch(work); err != nil || !b.Ended {
				t.Errorf("finish stale pass: batch=%+v error=%v", b, err)
			}
		}()
		got := WaitTopicPassesDone(t, dir)
		if len(got.ModelList) != 0 || got.StaleVectorModel != "" || got.DeletionPassProgress != nil || got.StalePassProgress != nil {
			t.Fatalf("wait returned before both passes finished: %+v", got)
		}
	})
}

func TestTopicPassObservations_DistinguishesProgress(t *testing.T) {
	for _, tc := range []struct {
		name string
		next *int64
		want string
	}{
		{name: "moving", next: new(int64(1024)), want: "deletion_row=1024"},
		{name: "stalled", next: new(int64(256)), want: "deletion_row=256"},
		{name: "cleared", want: "deletion_row=NULL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started := time.Now()
			progress := topicPassObservations{started: started}
			state := store.TopicEmbeddingState{
				CurrentModel: UpgradeFakeModelIDBeta, Phase: store.TopicPhaseSteady, PhaseNumber: 2,
				ModelList: []string{UpgradeFakeModelIDAlpha}, DeletionPassProgress: new(int64(256)),
				UpgradeStartNumber: new(int64(1)), StalePassProgress: new(int64(128)), StaleVectorModel: UpgradeFakeModelIDBeta,
			}
			progress.observe(started, state)
			state.DeletionPassProgress = tc.next
			if tc.next == nil {
				state.ModelList, state.StalePassProgress, state.StaleVectorModel = nil, nil, ""
			}
			var got string
			for elapsed := 10 * time.Second; elapsed <= 3*time.Minute; elapsed += 10 * time.Second {
				got = progress.observe(started.Add(elapsed), state)
			}
			for _, want := range []string{"phase=\"steady\"", "phase_number=2", "upgrade_start_number=1", "elapsed=0s deletion_row=256 stale_row=128", "elapsed=3m0s " + tc.want} {
				if !strings.Contains(got, want) {
					t.Errorf("diagnostic missing %q: %s", want, got)
				}
			}
			if strings.Contains(got, "0x") {
				t.Fatalf("diagnostic printed a pointer address: %s", got)
			}
			if len(progress.samples) > 12 {
				t.Fatalf("progress history grew beyond its bounded samples: %d", len(progress.samples))
			}
			if tc.next == nil && !strings.Contains(got, "stale_row=NULL obsolete_models=0 stale_note=false") {
				t.Fatalf("diagnostic did not distinguish finished passes: %s", got)
			}
		})
	}
}
