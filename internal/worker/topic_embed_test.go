package worker_test

// Scope: the Topic model reconciliation's routing decisions and error
// propagation and complete model-switch state (SR-11.1, SR-10.1).
// Runtime wiring, serve startup, KNN behaviour and the embed worker are
// covered separately.

import (
	"context"
	"reflect"
	"slices"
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
		{"upgrade", startup.KindUpgrade, alpha, true},
		{"resume", startup.KindResumeUpgrade, alpha, true},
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
					reconcileErr = worker.ReconcileTopicModel(ctx, s, startup.Decision{Kind: tc.kind, ConfigModelID: beta}, beta, topicModelFake(t))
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
					if tc.kind == startup.KindUpgrade || tc.kind == startup.KindResumeUpgrade {
						want.Phase = store.TopicPhaseMessageUpgrade
						want.PhaseNumber = 1
						start := want.PhaseNumber
						want.UpgradeStartNumber = &start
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

// SR-11.1/11.2/11.3/11.6: the complete transition matrix. Production
// transitions build each starting state; only pass progress and a former
// model already purged from the list use the whole-record seed.
func TestTopicModel_ModelSwitchPaths(t *testing.T) {
	ctx := context.Background()
	a, b, c := testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDBeta, testkit.UpgradeFakeModelIDGamma
	state := func(model, phase string, number int64, start *int64, list []string, note string) store.TopicEmbeddingState {
		return store.TopicEmbeddingState{CurrentModel: model, Phase: phase, PhaseNumber: number, UpgradeStartNumber: start, ModelList: list, StaleVectorModel: note}
	}
	n := func(v int64) *int64 { return &v }
	for _, tc := range []struct {
		name           string
		setup          []string // models to record in order; phase starts after B when requested
		phase          bool
		progress       bool
		removed        bool
		kind           startup.DecisionKind
		active, config string
		want           store.TopicEmbeddingState
		write          bool
	}{
		{"upgrade from steady", nil, false, false, false, startup.KindUpgrade, a, b, state(b, store.TopicPhaseMessageUpgrade, 1, n(1), []string{a}, ""), true},
		{"resume keeps incoming and progress", []string{b}, false, true, false, startup.KindResumeUpgrade, a, b, state(b, store.TopicPhaseMessageUpgrade, 1, n(1), []string{a}, ""), false},
		{"resume supersedes and discards progress", []string{b}, false, true, false, startup.KindResumeUpgrade, a, c, state(c, store.TopicPhaseMessageUpgrade, 2, n(2), []string{a, b}, ""), true},
		{"new upgrade during reembed", []string{b}, true, true, false, startup.KindUpgrade, b, c, state(c, store.TopicPhaseMessageUpgrade, 3, n(3), []string{a, b}, ""), true},
		{"upgrade back while listed sets note", []string{b}, true, true, false, startup.KindUpgrade, b, a, state(a, store.TopicPhaseMessageUpgrade, 3, n(3), []string{b}, a), true},
		{"upgrade back after list removal clears note", nil, false, true, true, startup.KindUpgrade, b, a, state(a, store.TopicPhaseMessageUpgrade, 1, n(1), []string{b}, ""), true},
		{"later normal start starts phase preserving progress", []string{b}, false, true, false, startup.KindNormalStartup, b, b, state(b, store.TopicPhaseReembed, 2, n(1), []string{a}, ""), true},
		{"later phase start preserves note", []string{b, a}, false, true, false, startup.KindNormalStartup, a, a, state(a, store.TopicPhaseReembed, 3, n(2), []string{b}, a), true},
		{"abandoned before flip", []string{b}, false, true, false, startup.KindNormalStartup, a, a, state(a, store.TopicPhaseSteady, 1, n(1), []string{b}, a), true},
		{"cancel abandons incoming", []string{b}, false, true, false, startup.KindCancelUpgrade, a, a, state(a, store.TopicPhaseSteady, 1, n(1), []string{b}, a), true},
		{"defensive reverted resume", []string{b}, false, true, false, startup.KindResumeUpgrade, a, a, state(a, store.TopicPhaseMessageUpgrade, 2, n(2), []string{b}, a), true},
		{"steady model switch", nil, false, true, true, startup.KindNormalStartup, a, a, state(a, store.TopicPhaseSteady, 0, nil, []string{b}, ""), true},
		{"switch clears an earlier note", []string{b, a}, false, true, false, startup.KindUpgrade, a, c, state(c, store.TopicPhaseMessageUpgrade, 3, n(3), []string{b, a}, ""), true},
		{"normal reembed restart keeps progress", []string{b}, true, true, false, startup.KindNormalStartup, b, b, state(b, store.TopicPhaseReembed, 2, n(1), []string{a}, ""), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			s, err := store.Open(dir)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			rec := testkit.RecordTopicTx(t, s)
			if err := s.RecordTopicModelAtNormalStart(ctx, a); err != nil {
				t.Fatal(err)
			}
			for _, model := range tc.setup {
				if err := s.RecordTopicModelAtUpgradeStart(ctx, model); err != nil {
					t.Fatal(err)
				}
			}
			if tc.phase {
				if changed, err := s.StartTopicReembedPhase(ctx, b); err != nil || !changed {
					t.Fatalf("start phase: %v, %v", changed, err)
				}
			}
			before := testkit.TopicEmbeddingSnapshot(t, dir)
			want := tc.want
			if tc.removed {
				before = state(b, store.TopicPhaseSteady, 0, nil, []string{}, b)
			}
			if tc.progress {
				before.DeletionPassProgress, before.StalePassProgress = n(testkit.TopicModelDeletionProgress), n(testkit.TopicModelStaleProgress)
				if _, err := s.TestOnlySeedTopicEmbeddingState(ctx, before); err != nil {
					t.Fatal(err)
				}
				if !tc.write || tc.want.Phase == store.TopicPhaseReembed {
					want.DeletionPassProgress, want.StalePassProgress = before.DeletionPassProgress, before.StalePassProgress
				}
			}
			testkit.SeedTopicModelData(t, s)
			data := testkit.ReadTopicDataSnapshot(t, s)
			count := len(rec.Records())
			decision := startup.Decision{Kind: tc.kind, ConfigModelID: tc.config}
			if err := worker.ReconcileTopicModel(ctx, s, decision, tc.active, topicModelFake(t)); err != nil {
				t.Fatal(err)
			}
			got := testkit.WaitTopicEmbeddingState(t, dir, tc.name, func(got store.TopicEmbeddingState) bool { return reflect.DeepEqual(got, want) })
			if slices.Contains(got.ModelList, got.CurrentModel) {
				t.Fatal("current model is listed")
			}
			writes := rec.Records()[count:]
			wantWrites := 0
			if tc.write {
				wantWrites = 1
			}
			if len(writes) != wantWrites {
				t.Fatalf("transactions=%+v; want %d state writes", writes, wantWrites)
			}
			for _, r := range writes {
				if r.Kind != store.TopicTxEmbeddingState || !r.Committed || len(r.Statements) != 1 {
					t.Fatalf("state write=%+v", r)
				}
				st := r.Statements[0]
				if st.Table != store.TopicTableBookkeeping || st.Bookkeeping != store.TopicBookEmbeddingState || st.Kind != store.TopicStmtUpdate || st.Rows != 1 {
					t.Fatalf("non-singleton write=%+v", r)
				}
			}
			count = len(rec.Records())
			if err := worker.ReconcileTopicModel(ctx, s, decision, tc.active, topicModelFake(t)); err != nil {
				t.Fatal(err)
			}
			if len(rec.Records()) != count || !reflect.DeepEqual(testkit.TopicEmbeddingSnapshot(t, dir), want) {
				t.Fatal("same decision was not idempotent")
			}
			if tc.kind == startup.KindCancelUpgrade {
				if err := worker.ReconcileTopicModel(ctx, s, startup.Decision{Kind: startup.KindNormalStartup}, tc.active, topicModelFake(t)); err != nil {
					t.Fatal(err)
				}
				if len(rec.Records()) != count || !reflect.DeepEqual(testkit.TopicEmbeddingSnapshot(t, dir), want) {
					t.Fatal("normal start after cancel changed state")
				}
			}
			if !reflect.DeepEqual(testkit.ReadTopicDataSnapshot(t, s), data) {
				t.Fatal("reconciliation changed value, index, vector, lease or spacing data")
			}
		})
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
