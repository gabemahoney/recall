package worker_test

// Scope: the Topic model reconciliation's routing decisions and error
// propagation (SR-11.1, SR-10.1). Runtime wiring, serve startup, model-switch
// mechanics and the embed worker are covered separately.

import (
	"context"
	"reflect"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/startup"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

func TestTopicModel_ReconciliationDecisions(t *testing.T) {
	ctx := context.Background()
	alpha, beta := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta
	for _, tc := range []struct {
		name     string
		kind     startup.DecisionKind
		previous string
		writes   bool
	}{
		{"first run", startup.KindFirstRunInit, "", true},
		{"normal empty", startup.KindNormalStartup, "", true},
		{"normal another model", startup.KindNormalStartup, alpha, true},
		{"cancel", startup.KindCancelUpgrade, alpha, true},
		{"upgrade", startup.KindUpgrade, alpha, false},
		{"resume", startup.KindResumeUpgrade, alpha, false},
	} {
		for _, hasEmbedder := range []bool{true, false} {
			name := tc.name
			if !hasEmbedder {
				name += " without embedder"
			}
			t.Run(name, func(t *testing.T) {
				s, err := store.Open(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = s.Close() })
				rec := testkit.RecordTopicTx(t, s)
				if tc.previous != "" {
					if err := s.RecordTopicModelAtNormalStart(ctx, tc.previous); err != nil {
						t.Fatal(err)
					}
				}
				before, err := s.ReadTopicEmbeddingState(ctx)
				if err != nil {
					t.Fatal(err)
				}
				count := len(rec.Records())
				var reconcileErr error
				if hasEmbedder {
					reconcileErr = worker.ReconcileTopicModel(ctx, s, startup.Decision{Kind: tc.kind}, beta, topicModelFake(t))
				} else {
					reconcileErr = worker.ReconcileTopicModel(ctx, s, startup.Decision{Kind: tc.kind}, beta, nil)
				}
				if reconcileErr != nil {
					t.Fatal(reconcileErr)
				}
				want := before
				delta := 0
				if hasEmbedder && tc.writes {
					want = store.TopicEmbeddingState{CurrentModel: beta, Phase: store.TopicPhaseSteady, ModelList: []string{}}
					if tc.previous != "" {
						want.ModelList = []string{tc.previous}
					}
					delta = 1
				}
				got, err := s.ReadTopicEmbeddingState(ctx)
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("record=%+v, err=%v, want %+v", got, err, want)
				}
				if len(rec.Records()) != count+delta {
					t.Fatalf("reconciliation emitted %d records, want %d", len(rec.Records())-count, delta)
				}
			})
		}
	}
	// A nil store proves the no-embedder path does not even read bookkeeping.
	if err := worker.ReconcileTopicModel(ctx, nil, startup.Decision{}, "", nil); err != nil {
		t.Fatal(err)
	}
}

func TestTopicModel_WriteFailureIsReturnedWithoutChangingTheRecord(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	rec := testkit.RecordTopicTx(t, s)
	before, err := s.ReadTopicEmbeddingState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	err = worker.ReconcileTopicModel(ctx, s, startup.Decision{Kind: startup.KindNormalStartup}, testkit.UpgradeFakeModelIDAlpha, topicModelFake(t))
	if err == nil || !strings.Contains(err.Error(), "record active Topic model") {
		t.Fatalf("failure=%v, want contextual write failure", err)
	}
	after, err := store.ReadTopicEmbeddingStateFromDir(ctx, dir)
	if err != nil || !reflect.DeepEqual(after, before) || len(rec.Records()) != 0 {
		t.Fatalf("failed write changed record: %+v, err %v", after, err)
	}
}

// topicModelFake is a real deterministic embedder; reconciliation needs only
// its presence and sends no text to it.
func topicModelFake(t *testing.T) *fake.Embedder {
	t.Helper()
	table, err := fake.NewConceptTable(map[string][]string{testkit.TopicAddValueFirst: {testkit.TopicAddValueSecond}})
	if err != nil {
		t.Fatal(err)
	}
	embedder, err := fake.New(table)
	if err != nil {
		t.Fatal(err)
	}
	return embedder
}
