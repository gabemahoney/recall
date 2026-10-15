package worker_test

// Scope: the Topic model reconciliation's routing decisions and error
// propagation and complete model-switch state (SR-11.1, SR-10.1).
// Also covers the Topic producer: bounds, split outcomes, availability,
// retries, races, lifecycle and the shared gate (SR-10.1/4/5/6/7/8).

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/embedgate"
	"math"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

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

func TestTopicEmbedClassifier(t *testing.T) {
	good := testkit.TopicStoreVector(0)
	nan := slices.Clone(good)
	nan[0] = float32(math.NaN())
	inf := slices.Clone(good)
	inf[0] = float32(math.Inf(1))
	cases := []struct {
		name     string
		vectors  [][]float32
		err      error
		canceled bool
		want     worker.TopicEmbedClass
	}{
		{name: "success", vectors: [][]float32{good}, want: worker.TopicEmbedOK},
		{name: "missing vector", want: worker.TopicEmbedMalformed},
		{name: "extra vector", vectors: [][]float32{good, good}, want: worker.TopicEmbedMalformed},
		{name: "wrong dimension", vectors: [][]float32{good[1:]}, want: worker.TopicEmbedMalformed},
		{name: "NaN", vectors: [][]float32{nan}, want: worker.TopicEmbedMalformed},
		{name: "infinite", vectors: [][]float32{inf}, want: worker.TopicEmbedMalformed},
		{name: "transport", err: &core.BackendUnreachableError{Op: "embed", Err: errors.New("transport")}, want: worker.TopicEmbedUnavailable},
		{name: "call timeout", err: &core.BackendUnreachableError{Op: "embed", Err: context.DeadlineExceeded}, want: worker.TopicEmbedUnavailable},
		{name: "shutdown overrides success", vectors: [][]float32{good}, canceled: true, want: worker.TopicEmbedShutdown},
		{name: "shutdown overrides rejection", err: &core.BackendRejectedInputError{StatusCode: 422, Err: errors.New("refused")}, canceled: true, want: worker.TopicEmbedShutdown},
	}
	for _, status := range []int{0, 400, 413, 422, 401, 403, 404, 408, 409, 429, 500, 502, 503} {
		want := worker.TopicEmbedUnavailable
		if status == 0 {
			want = worker.TopicEmbedMalformed
		}
		if status == 400 || status == 413 || status == 422 {
			want = worker.TopicEmbedRefused
		}
		cases = append(cases, struct {
			name     string
			vectors  [][]float32
			err      error
			canceled bool
			want     worker.TopicEmbedClass
		}{name: fmt.Sprint(status), err: fmt.Errorf("wrapped: %w", &core.BackendRejectedInputError{Op: "embed", StatusCode: status, Err: errors.New("backend")}), want: want})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			if got := worker.ClassifyTopicEmbed(ctx, 1, tc.vectors, tc.err); got != tc.want {
				t.Fatalf("class=%s want %s", got, tc.want)
			}
		})
	}
}

// The wrapper observes only the Embedder interface: captured arguments prove
// text/order/no-truncation, while hooks control externally observable outages.
type tweEmbedder struct {
	core.Embedder
	mu        sync.Mutex
	calls     [][]string
	noTrunc   []bool
	probes    int
	embedHook func(context.Context, []string) ([][]float32, error)
	probeHook func(context.Context) (core.ProbeResult, error)
}

func (e *tweEmbedder) Embed(ctx context.Context, in []string) ([][]float32, error) {
	e.mu.Lock()
	e.calls = append(e.calls, slices.Clone(in))
	e.noTrunc = append(e.noTrunc, core.NoTruncation(ctx))
	hook := e.embedHook
	e.mu.Unlock()
	if hook != nil {
		return hook(ctx, in)
	}
	return e.Embedder.Embed(ctx, in)
}
func (e *tweEmbedder) Probe(ctx context.Context) (core.ProbeResult, error) {
	e.mu.Lock()
	e.probes++
	hook := e.probeHook
	e.mu.Unlock()
	if hook != nil {
		return hook(ctx)
	}
	return e.Embedder.Probe(ctx)
}
func (e *tweEmbedder) snapshot() ([][]string, int) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.calls), e.probes
}
func (e *tweEmbedder) hooks(emb func(context.Context, []string) ([][]float32, error), probe func(context.Context) (core.ProbeResult, error)) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.embedHook, e.probeHook = emb, probe
}

type tweWorld struct {
	s     *store.Store
	dir   string
	clock *tcwClock
	rec   *testkit.TopicTxRecorder
	e     *tweEmbedder
	gate  *embedgate.Gate
	log   bytes.Buffer
}

func tweNew(t *testing.T) *tweWorld {
	t.Helper()
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	clock := &tcwClock{now: testkit.TopicStoreClockBase, waiters: map[*tcwWaiter]struct{}{}}
	s.SetClock(clock.Now)
	s.SetTopicSleep(clock.StoreSleep)
	w := &tweWorld{s: s, dir: dir, clock: clock, rec: testkit.RecordTopicTx(t, s), e: &tweEmbedder{Embedder: topicModelFake(t)}, gate: embedgate.New(embedgate.Options{})}
	if err := s.RecordTopicModelAtNormalStart(context.Background(), testkit.UpgradeFakeModelIDAlpha); err != nil {
		t.Fatal(err)
	}
	return w
}
func (w *tweWorld) seed(t *testing.T, owner string, values []string) store.TopicSeedResult {
	t.Helper()
	in := store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{testkit.TopicStoreKeys[0]}}
	for _, v := range values {
		in.Values = append(in.Values, store.TopicSeedValue{Bytes: []byte(v)})
	}
	got, err := w.s.TestOnlySeedTopicValues(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	return got
}
func (w *tweWorld) worker(t *testing.T, gate *embedgate.Gate, wake <-chan struct{}) *worker.TopicEmbed {
	t.Helper()
	got, err := worker.NewTopicEmbed(worker.TopicEmbedOptions{Store: w.s, Embedder: w.e, Gate: gate, Clock: w.clock, Wake: wake, Log: &w.log})
	if err != nil {
		t.Fatal(err)
	}
	return got
}
func tweRound(t *testing.T, w *worker.TopicEmbed) worker.TopicEmbedStats {
	t.Helper()
	got, err := w.Round(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return got
}
func tweOwner() string      { return testkit.JSONLPosterID(testkit.JSONLBotOne) }
func tweOtherOwner() string { return testkit.JSONLPosterID(testkit.JSONLBotTwo) }
func tweStrings(values [][]byte) []string {
	out := make([]string, len(values))
	for i, v := range values {
		out[i] = string(v)
	}
	return out
}
func (w *tweWorld) checkCalls(t *testing.T) {
	t.Helper()
	calls, _ := w.e.snapshot()
	for i, in := range calls {
		total := 0
		for _, v := range in {
			total += len(v)
		}
		if len(in) > worker.TopicEmbedMaxInputs || total > worker.TopicEmbedMaxBytes {
			t.Fatalf("call %d bounds: inputs=%d bytes=%d", i, len(in), total)
		}
		if !w.e.noTrunc[i] {
			t.Fatalf("call %d allowed truncation", i)
		}
	}
	rec := testkit.ReadGateRecord(t, w.gate)
	testkit.CheckGate(t, rec, testkit.GateTopicInputViolations)
	testkit.CheckGate(t, rec, testkit.GateTopicChecks...)
	for _, b := range rec.Batches {
		if b.Kind != embedgate.KindTopicWork || b.Completed.IsZero() {
			t.Fatalf("worker batch=%+v", b)
		}
	}
	var last time.Time
	for _, r := range w.rec.Records() {
		if r.Kind == store.TopicTxWorker && r.Committed && !r.EarlyAttempt {
			if !last.IsZero() && r.Began.Sub(last) < store.TopicBatchSpacing {
				t.Fatalf("spacing=%s", r.SpacingEnd.Sub(last))
			}
			last = r.SpacingEnd
		}
	}
}

func TestTopicEmbedDrainAndBounds(t *testing.T) {
	for _, tc := range testkit.TopicWorkerBounds() {
		t.Run(tc.Name, func(t *testing.T) {
			w := tweNew(t)
			w.seed(t, tweOwner(), tc.Values)
			wk := w.worker(t, w.gate, nil)
			first := tweRound(t, wk)
			if first.Inputs != tc.FirstInputs || first.Applied != tc.FirstInputs {
				t.Fatalf("first=%+v want %d", first, tc.FirstInputs)
			}
			for remaining := len(tc.Values) - first.Applied; remaining > 0; {
				got := tweRound(t, wk)
				if got.Applied == 0 {
					t.Fatal("drain stalled")
				}
				remaining -= got.Applied
			}
			if got := tweRound(t, wk); got.Inputs != 0 {
				t.Fatalf("drained round=%+v", got)
			}
			calls, _ := w.e.snapshot()
			flat := []string{}
			for _, in := range calls {
				flat = append(flat, in...)
			}
			want := []string{}
			for _, v := range tc.Values {
				want = append(want, core.TopicEmbeddingText([]string{testkit.TopicStoreKeys[0].Written}, v))
			}
			if !slices.Equal(flat, want) {
				t.Fatal("embedding texts changed order or bytes")
			}
			if tc.Name == "at byte bound" {
				sum := 0
				for _, v := range calls[0] {
					sum += len(v)
				}
				if sum != worker.TopicEmbedMaxBytes {
					t.Fatalf("exact bytes=%d", sum)
				}
			}
			testkit.WaitTopicEmbedded(t, w.dir)
			w.checkCalls(t)
		})
	}
	for _, gated := range []bool{true, false} {
		t.Run(fmt.Sprintf("two owners gated=%v", gated), func(t *testing.T) {
			w := tweNew(t)
			values := []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond}
			for _, o := range []string{tweOwner(), tweOtherOwner()} {
				w.seed(t, o, values)
			}
			gate := w.gate
			if !gated {
				gate = nil
			}
			got := tweRound(t, w.worker(t, gate, nil))
			if got.Applied != len(values)*2 {
				t.Fatalf("drain=%+v", got)
			}
			for _, o := range []string{tweOwner(), tweOtherOwner()} {
				for _, v := range values {
					vec, err := w.e.Embedder.EmbedOne(context.Background(), core.TopicEmbeddingText([]string{testkit.TopicStoreKeys[0].Written}, v))
					if err != nil {
						t.Fatal(err)
					}
					p, err := w.s.ReadTopicKNN(context.Background(), store.TopicKNNQuery{TopicLexicalQuery: store.TopicLexicalQuery{Owner: o, AllTopics: true, Depth: int64(len(values)), Take: int64(len(values))}, Vector: vec})
					if err != nil {
						t.Fatal(err)
					}
					found := false
					for _, h := range p.Hits {
						if string(h.Bytes) == v && math.Abs(h.Score) < 1e-6 {
							found = true
						}
					}
					if !found {
						t.Fatal("persisted vector differs from embedding text vector")
					}
				}
			}
			w.checkCalls(t)
		})
	}
}

func TestTopicEmbedSplitFailureAndRetry(t *testing.T) {
	for _, charged := range []bool{false, true} {
		t.Run(fmt.Sprintf("charged=%v", charged), func(t *testing.T) {
			w := tweNew(t)
			vals := testkit.TopicWorkerFailureValues(charged)
			w.seed(t, tweOwner(), vals)
			f := w.e.Embedder.(*fake.Embedder)
			if charged {
				f.ArmChargedFailure(fake.EnvFakeChargedFailureMarker)
			} else {
				f.ArmRefusal(fake.EnvFakeRefuseMarker)
			}
			wk := w.worker(t, w.gate, nil)
			got := tweRound(t, wk)
			if got.Applied != len(vals) {
				t.Fatalf("first=%+v", got)
			}
			calls, probes := w.e.snapshot()
			if len(calls) != 1+len(vals) || len(calls[0]) != len(vals) {
				t.Fatalf("split calls=%d", len(calls))
			}
			for i, in := range calls[1:] {
				if len(in) != 1 || in[0] != calls[0][i] {
					t.Fatal("split changed original order")
				}
			}
			wantProbes := 0
			if charged {
				wantProbes = 1
			}
			if probes != wantProbes {
				t.Fatalf("probes=%d want %d", probes, wantProbes)
			}
			counts := testkit.TopicEmbeddingCounts(t, w.dir)
			if charged {
				if counts.Pending != 1 || counts.Failed != 0 {
					t.Fatalf("multi failure was charged: %+v", counts)
				}
				for i := 0; i < 2; i++ {
					if got := tweRound(t, wk); got.Inputs != 1 {
						t.Fatalf("single retry=%+v", got)
					}
				}
			}
			counts = testkit.TopicEmbeddingCounts(t, w.dir)
			if counts.Failed != 1 || counts.Pending != 0 {
				t.Fatalf("failed figures=%+v", counts)
			}
			before, _ := w.e.snapshot()
			if got := tweRound(t, wk); got.Inputs != 0 {
				t.Fatalf("early retry=%+v", got)
			}
			after, _ := w.e.snapshot()
			if len(after) != len(before) {
				t.Fatal("retried before due")
			}
			f.ReleaseInjection()
			w.clock.Advance(testkit.TopicEmbedRetryMinutes[0])
			if got := tweRound(t, wk); got.Applied != 1 {
				t.Fatalf("recovered retry=%+v", got)
			}
			testkit.WaitTopicEmbedded(t, w.dir)
			vec, _ := f.EmbedOne(context.Background(), core.TopicEmbeddingText([]string{testkit.TopicStoreKeys[0].Written}, vals[1]))
			p, err := w.s.ReadTopicKNN(context.Background(), store.TopicKNNQuery{TopicLexicalQuery: store.TopicLexicalQuery{Owner: tweOwner(), AllTopics: true, Depth: int64(len(vals)), Take: int64(len(vals))}, Vector: vec})
			if err != nil {
				t.Fatal(err)
			}
			if len(p.Hits) != len(vals) {
				t.Fatalf("recovered value missing from semantic search: %d hits", len(p.Hits))
			}
			w.checkCalls(t)
		})
	}
	t.Run("input byte limit isolates refusal", func(t *testing.T) {
		w := tweNew(t)
		w.seed(t, tweOwner(), []string{testkit.TopicAddValueFirst, testkit.TopicWorkerOverLimitValue})
		w.e.Embedder.(*fake.Embedder).SetInputByteLimit(testkit.TopicWorkerInputLimit)
		tweRound(t, w.worker(t, w.gate, nil))
		if got := testkit.TopicEmbeddingCounts(t, w.dir); got.Failed != 1 || got.Pending != 0 {
			t.Fatalf("figures=%+v", got)
		}
		w.checkCalls(t)
	})
}

func TestTopicEmbedUnavailableAndMalformedProbe(t *testing.T) {
	for _, malformed := range []bool{false, true} {
		t.Run(fmt.Sprintf("malformed=%v", malformed), func(t *testing.T) {
			w := tweNew(t)
			w.seed(t, tweOwner(), []string{testkit.TopicAddValueFirst})
			marker := testkit.TopicLogMarker(t)
			backendErr := &core.BackendRejectedInputError{Op: "embed", StatusCode: 503, Err: errors.New(marker)}
			if malformed {
				backendErr.StatusCode = 0
			}
			w.e.hooks(func(context.Context, []string) ([][]float32, error) { return nil, backendErr }, func(context.Context) (core.ProbeResult, error) { return core.ProbeResult{}, errors.New(marker) })
			wk := w.worker(t, w.gate, nil)
			before := testkit.ReadTopicDataSnapshot(t, w.s)
			got := tweRound(t, wk)
			if !got.Unavailable || got.Applied != 0 {
				t.Fatalf("unavailable=%+v", got)
			}
			for i := 0; i < 3; i++ {
				if got := tweRound(t, wk); !got.Unavailable || got.Inputs != 0 {
					t.Fatalf("paused round=%+v", got)
				}
			}
			if after := testkit.ReadTopicDataSnapshot(t, w.s); !reflect.DeepEqual(before, after) {
				t.Fatal("unavailable recorded a value attempt")
			}
			calls, _ := w.e.snapshot()
			if len(calls) != 1 {
				t.Fatalf("embedded while down: %d calls", len(calls))
			}
			for _, b := range testkit.ReadGateRecord(t, w.gate).Batches {
				if b.Completed.IsZero() {
					t.Fatal("paused worker retained admission")
				}
			}
			if strings.Contains(w.log.String(), marker) || strings.Contains(w.log.String(), testkit.TopicAddValueFirst) {
				t.Fatal("backend or input leaked in diagnostics")
			}
			w.e.hooks(nil, nil)
			if got := tweRound(t, wk); got.Applied != 1 {
				t.Fatalf("recovery=%+v", got)
			}
			testkit.WaitTopicEmbedded(t, w.dir)
			w.checkCalls(t)
		})
	}
}

func TestTopicEmbedBackgroundBackoffWakePollAndStop(t *testing.T) {
	t.Run("backoff", func(t *testing.T) {
		w := tweNew(t)
		w.seed(t, tweOwner(), []string{testkit.TopicAddValueFirst})
		w.e.hooks(func(context.Context, []string) ([][]float32, error) {
			return nil, &core.BackendRejectedInputError{StatusCode: 503, Err: errors.New("down")}
		}, func(context.Context) (core.ProbeResult, error) { return core.ProbeResult{}, errors.New("down") })
		wake := make(chan struct{}, 1)
		wk := w.worker(t, w.gate, wake)
		if err := wk.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { wk.Stop(context.Background()) })
		delays := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, 1600 * time.Millisecond, 3200 * time.Millisecond, 5 * time.Second, 5 * time.Second}
		for i, d := range delays {
			testkit.WaitTopicCondition(t, "worker backoff sleep", func() (bool, string) {
				s := w.clock.Sleeps()
				return len(s) > i && w.clock.Sleeping() == 1, fmt.Sprint(s)
			})
			s := w.clock.Sleeps()
			if s[i] != d {
				t.Fatalf("backoff[%d]=%s want %s", i, s[i], d)
			}
			calls, probes := w.e.snapshot()
			select {
			case wake <- struct{}{}:
			default:
			}
			if len(calls) != 1 || probes != i {
				t.Fatalf("paused calls=%d probes=%d", len(calls), probes)
			}
			w.clock.Advance(d)
		}
		testkit.WaitTopicCondition(t, "next backoff", func() (bool, string) { return len(w.clock.Sleeps()) > len(delays), fmt.Sprint(w.clock.Sleeps()) })
		w.e.hooks(nil, nil)
		w.clock.Advance(5 * time.Second)
		testkit.WaitTopicEmbedded(t, w.dir)
		if err := wk.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
		if w.clock.Sleeping() != 0 {
			t.Fatal("sleep survives Stop")
		}
		w.checkCalls(t)
	})
	for _, notify := range []bool{false, true} {
		t.Run(fmt.Sprintf("write wake=%v", notify), func(t *testing.T) {
			w := tweNew(t)
			wake, unsubscribe := w.s.SubscribeTopicWrites()
			defer unsubscribe()
			if !notify {
				wake = nil
			}
			wk := w.worker(t, w.gate, wake)
			if err := wk.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { wk.Stop(context.Background()) })
			testkit.WaitTopicCondition(t, "initial poll", func() (bool, string) { return w.clock.Sleeping() == 1, "worker not polling" })
			before := w.clock.Now()
			_, err := w.s.AddTopicValues(context.Background(), store.TopicAddRequest{Owner: tweOwner(), Key: store.TopicAddKey(testkit.TopicStoreKeys[0]), Values: [][]byte{[]byte(testkit.TopicAddValueFirst)}}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if !notify {
				w.clock.Advance(worker.DefaultTopicEmbedPollInterval)
			}
			testkit.WaitTopicEmbedded(t, w.dir)
			if notify && !w.clock.Now().Equal(before) {
				t.Fatal("notification required clock advance")
			}
			if err := wk.Stop(context.Background()); err != nil {
				t.Fatal(err)
			}
			w.checkCalls(t)
		})
	}
	for _, where := range []string{"gate", "embed", "probe"} {
		t.Run("stop "+where, func(t *testing.T) {
			w := tweNew(t)
			w.s.DB().SetMaxOpenConns(1)
			w.seed(t, tweOwner(), []string{testkit.TopicAddValueFirst})
			var release func()
			switch where {
			case "gate":
				stretch := w.gate.StartStretch(testkit.GateProducerA)
				release = stretch.End
			case "embed":
				block := testkit.NewBlockingEmbedder(w.e.Embedder)
				w.e.Embedder = block
				release = block.Release
			case "probe":
				w.e.hooks(func(context.Context, []string) ([][]float32, error) {
					return nil, &core.BackendRejectedInputError{Err: errors.New("malformed")}
				}, func(ctx context.Context) (core.ProbeResult, error) {
					<-ctx.Done()
					return core.ProbeResult{}, ctx.Err()
				})
				release = func() {}
			}
			defer release()
			before := testkit.ReadTopicDataSnapshot(t, w.s)
			wk := w.worker(t, w.gate, nil)
			if err := wk.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			testkit.WaitTopicCondition(t, "worker blocked at "+where, func() (bool, string) {
				calls, probes := w.e.snapshot()
				blocked := len(calls) > 0
				if where == "gate" {
					blocked = w.gate.Waiting().TopicWork > 0
				}
				if where == "probe" {
					blocked = probes > 0
				}
				return blocked, "not blocked"
			})
			w.seed(t, tweOtherOwner(), []string{testkit.TopicAddValueSecond})
			before = testkit.ReadTopicDataSnapshot(t, w.s)
			ctx, cancel := context.WithTimeout(context.Background(), testkit.GatePollDeadline)
			defer cancel()
			if err := wk.Stop(ctx); err != nil {
				t.Fatal(err)
			}
			if err := wk.Stop(ctx); err != nil {
				t.Fatal(err)
			}
			release()
			if w.gate.Waiting().Total() != 0 {
				t.Fatal("waiting gate survives Stop")
			}
			if after := testkit.ReadTopicDataSnapshot(t, w.s); !reflect.DeepEqual(before, after) {
				t.Fatal("canceled work wrote an outcome")
			}
			w.checkCalls(t)
			if err := w.s.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTopicEmbedRacesDiscardAndRebuild(t *testing.T) {
	for _, change := range []string{"remove", "delete", "key version", "model"} {
		t.Run(change, func(t *testing.T) {
			w := tweNew(t)
			w.s.DB().SetMaxOpenConns(1)
			vals := []string{testkit.TopicAddValueFirst}
			w.seed(t, tweOwner(), vals)
			blocked := testkit.NewBlockingEmbedder(w.e.Embedder)
			w.e.Embedder = blocked
			defer blocked.Release()
			wk := w.worker(t, w.gate, nil)
			result := make(chan worker.TopicEmbedStats, 1)
			errs := make(chan error, 1)
			go func() { got, err := wk.Round(context.Background()); result <- got; errs <- err }()
			testkit.WaitTopicCondition(t, "held embed", func() (bool, string) { return blocked.EmbedCalls() == 1, "no call" })
			// A real writer commits while Embed is blocked: no store write lock or
			// transaction may span the backend call.
			ctx, cancel := context.WithTimeout(context.Background(), testkit.GatePollDeadline)
			defer cancel()
			var err error
			switch change {
			case "remove":
				_, err = w.s.RemoveTopicValues(ctx, store.TopicRemoveRequest{Owner: tweOwner(), FoldedKey: testkit.TopicStoreKeys[0].Folded, Values: [][]byte{[]byte(vals[0])}})
			case "delete":
				_, err = w.s.DeleteTopic(ctx, store.TopicDeleteRequest{Owner: tweOwner(), FoldedKey: testkit.TopicStoreKeys[0].Folded})
			case "key version":
				page, e := w.s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: tweOwner(), FoldedKey: testkit.TopicStoreKeys[0].Folded, Limit: 1})
				if e != nil {
					t.Fatal(e)
				}
				_, _, err = w.s.TestOnlySeedTopicKeyVersion(ctx, tweOwner(), page.TopicNumber)
			case "model":
				err = w.s.RecordTopicModelAtUpgradeStart(ctx, testkit.UpgradeFakeModelIDBeta)
			}
			if err != nil {
				t.Fatal(err)
			}
			blocked.Release()
			var got worker.TopicEmbedStats
			select {
			case got = <-result:
			case <-ctx.Done():
				t.Fatal("round did not finish")
			}
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
			if got.Applied != 0 || got.Discarded != 1 {
				t.Fatalf("stale outcome=%+v", got)
			}
			next := tweRound(t, wk)
			if change == "remove" || change == "delete" {
				if next.Inputs != 0 {
					t.Fatalf("removed value selected: %+v", next)
				}
			} else {
				if next.Applied != 1 {
					t.Fatalf("new version/model not retried: %+v", next)
				}
				state := testkit.TopicEmbeddingSnapshot(t, w.dir)
				if change == "model" && state.CurrentModel != testkit.UpgradeFakeModelIDBeta {
					t.Fatal("incoming model lost")
				}
			}
			if got := testkit.TopicEmbeddingCounts(t, w.dir); got.Failed != 0 || got.AwaitingReembed != 0 {
				t.Fatalf("race charged or left stale work: %+v", got)
			}
			w.checkCalls(t)
		})
	}
}

// Rule 3's hold is essential: while one message batch drains, later message
// batches cannot extend its turn and starve a waiting actual Topic producer.
func TestTopicEmbedGateMessageTurnHold(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := tweNew(t)
		w.seed(t, tweOwner(), []string{testkit.TopicAddValueFirst})
		wk := w.worker(t, w.gate, nil)
		stretch := w.gate.StartStretch(testkit.GateProducerA)
		defer stretch.End()
		first, err := w.gate.AdmitMessage(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { _, err := wk.Round(context.Background()); done <- err }()
		synctest.Wait()
		if w.gate.Waiting().TopicWork != 1 {
			t.Fatal("Topic worker not waiting")
		}
		next := testkit.SubmitGateBatch(context.Background(), w.gate, embedgate.KindMessage, 1)
		synctest.Wait()
		if next.Admitted() {
			t.Fatal("later message extended a held message turn")
		}
		first.Done()
		synctest.Wait()
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("waiting Topic work made no progress")
		}
		if !next.Admitted() {
			t.Fatal("message did not resume after one Topic batch")
		}
		next.Complete(t)
		stretch.End()
		testkit.CheckGate(t, testkit.ReadGateRecord(t, w.gate), testkit.GateTopicChecks...)
	})
}

func TestTopicEmbedGateReleasedBeforeProbeAndOutcomeWrites(t *testing.T) {
	for _, outcome := range []string{"success", "refused", "malformed", "unavailable"} {
		t.Run(outcome, func(t *testing.T) {
			w := tweNew(t)
			w.seed(t, tweOwner(), []string{testkit.TopicAddValueFirst})
			f := w.e.Embedder
			assertReleased := func() {
				for _, b := range testkit.ReadGateRecord(t, w.gate).Batches {
					if b.Completed.IsZero() {
						t.Error("admission held after embed returned")
					}
				}
			}
			probe := func(ctx context.Context) (core.ProbeResult, error) { assertReleased(); return f.Probe(ctx) }
			switch outcome {
			case "refused":
				w.e.hooks(func(context.Context, []string) ([][]float32, error) {
					return nil, &core.BackendRejectedInputError{StatusCode: 422, Err: errors.New("refused")}
				}, probe)
			case "malformed":
				w.e.hooks(func(context.Context, []string) ([][]float32, error) {
					return nil, &core.BackendRejectedInputError{Err: errors.New("malformed")}
				}, probe)
			case "unavailable":
				w.e.hooks(func(context.Context, []string) ([][]float32, error) {
					return nil, &core.BackendRejectedInputError{StatusCode: 503, Err: errors.New("down")}
				}, probe)
			}
			// An observer runs after the real commit, while Round is still on its
			// outcome-write stack: completion cannot be deferred to Round's return.
			var records []store.TopicTxStats
			w.s.SetTopicTxObserver(func(r store.TopicTxStats) {
				records = append(records, r)
				if r.Kind == store.TopicTxWorker {
					assertReleased()
				}
			})
			tweRound(t, w.worker(t, w.gate, nil))
			assertReleased()
			testkit.CheckTopicTxUntagged(t, records)
		})
	}
}

func TestTopicEmbedSplitCancellationDropsCollectedOutcomes(t *testing.T) {
	w := tweNew(t)
	w.seed(t, tweOwner(), []string{testkit.TopicAddValueFirst, testkit.TopicAddValueSecond})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	w.e.hooks(func(ctx context.Context, in []string) ([][]float32, error) {
		calls++
		if len(in) > 1 {
			return nil, &core.BackendRejectedInputError{StatusCode: 422, Err: errors.New("split")}
		}
		if calls == 3 {
			cancel()
		}
		return w.e.Embedder.Embed(ctx, in)
	}, nil)
	before := testkit.ReadTopicDataSnapshot(t, w.s)
	wk := w.worker(t, w.gate, nil)
	_, err := wk.Round(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel=%v", err)
	}
	if calls != 3 {
		t.Fatalf("calls=%d want batch plus two singles", calls)
	}
	if after := testkit.ReadTopicDataSnapshot(t, w.s); !reflect.DeepEqual(before, after) {
		t.Fatal("shutdown committed a collected outcome")
	}
	for _, b := range testkit.ReadGateRecord(t, w.gate).Batches {
		if b.Completed.IsZero() {
			t.Fatal("shutdown retained admission")
		}
	}
}

func TestTopicEmbedUnavailableSplitPreservesCompletedInputsOnly(t *testing.T) {
	w := tweNew(t)
	vals := testkit.TopicWorkerFailureValues(false)
	w.seed(t, tweOwner(), vals)
	calls := 0
	w.e.hooks(func(ctx context.Context, in []string) ([][]float32, error) {
		calls++
		if len(in) > 1 {
			return nil, &core.BackendRejectedInputError{StatusCode: 422, Err: errors.New("split")}
		}
		if calls == 3 {
			return nil, &core.BackendRejectedInputError{StatusCode: 503, Err: errors.New("down")}
		}
		return w.e.Embedder.Embed(ctx, in)
	}, nil)
	wk := w.worker(t, w.gate, nil)
	got := tweRound(t, wk)
	if !got.Unavailable || got.Applied != 1 || calls != 3 {
		t.Fatalf("partial split=%+v calls=%d", got, calls)
	}
	if counts := testkit.TopicEmbeddingCounts(t, w.dir); counts.Pending != 2 || counts.Failed != 0 {
		t.Fatalf("unavailable or unvisited inputs charged: %+v", counts)
	}
	w.e.hooks(nil, nil)
	if got := tweRound(t, wk); got.Applied != 2 {
		t.Fatalf("resume=%+v", got)
	}
	w.checkCalls(t)
}

func TestTopicEmbedGateDueRetryAlternatesWithMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := tweNew(t)
		value := testkit.TopicWorkerFailureValues(false)[1]
		w.seed(t, tweOwner(), []string{value})
		f := w.e.Embedder.(*fake.Embedder)
		f.ArmRefusal(fake.EnvFakeRefuseMarker)
		tweRound(t, w.worker(t, nil, nil))
		f.ReleaseInjection()
		w.clock.Advance(testkit.TopicEmbedRetryMinutes[0])
		w.seed(t, tweOwner(), tweStrings(testkit.TopicStoreBulkValues(worker.TopicEmbedMaxInputs)))
		wk := w.worker(t, w.gate, nil)
		stretch := w.gate.StartStretch(testkit.GateProducerA)
		defer stretch.End()
		first, err := w.gate.AdmitMessage(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		results := make(chan worker.TopicEmbedStats, 2)
		errs := make(chan error, 2)
		go func() {
			for i := 0; i < 2; i++ {
				got, err := wk.Round(context.Background())
				results <- got
				errs <- err
			}
		}()
		synctest.Wait()
		if w.gate.Waiting().TopicWork != 1 {
			t.Fatal("actual Topic work did not wait")
		}
		time.Sleep(time.Nanosecond)
		first.Done()
		synctest.Wait()
		firstTopic := <-results
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
		if firstTopic.Inputs != worker.TopicEmbedMaxInputs {
			t.Fatalf("pending prefix=%+v", firstTopic)
		}
		if w.gate.Waiting().TopicWork != 1 {
			t.Fatal("due retry not waiting for message turn")
		}
		time.Sleep(time.Nanosecond)
		message, err := w.gate.AdmitMessage(context.Background(), 1)
		if err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Nanosecond)
		message.Done()
		synctest.Wait()
		retry := <-results
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
		if retry.Inputs != 1 || retry.Applied != 1 {
			t.Fatalf("due retry=%+v", retry)
		}
		stretch.End()
		rec := testkit.ReadGateRecord(t, w.gate)
		if len(rec.Batches) != 4 {
			t.Fatalf("batches=%+v", rec.Batches)
		}
		for i, b := range rec.Batches {
			want := embedgate.KindMessage
			if i%2 == 1 {
				want = embedgate.KindTopicWork
			}
			if b.Kind != want || b.Completed.IsZero() {
				t.Fatalf("batch %d=%+v want %s", i, b, want)
			}
		}
		testkit.CheckGate(t, rec, testkit.GateTopicChecks...)
		testkit.CheckGate(t, rec, testkit.GateTopicInputViolations)
	})
}

func TestTopicEmbedOptionsPollAndLifecycle(t *testing.T) {
	for _, interval := range []time.Duration{0, 2 * worker.DefaultTopicEmbedPollInterval, worker.DefaultTopicEmbedPollInterval / 2} {
		t.Run(interval.String(), func(t *testing.T) {
			w := tweNew(t)
			wk, err := worker.NewTopicEmbed(worker.TopicEmbedOptions{Store: w.s, Embedder: w.e, Clock: w.clock, PollInterval: interval})
			if err != nil {
				t.Fatal(err)
			}
			if err := wk.Stop(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := wk.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := wk.Start(context.Background()); err != nil {
				t.Fatal(err)
			}
			testkit.WaitTopicCondition(t, "one idle poll", func() (bool, string) { return w.clock.Sleeping() == 1, fmt.Sprint(w.clock.Sleeps()) })
			want := interval
			if want <= 0 || want > worker.DefaultTopicEmbedPollInterval {
				want = worker.DefaultTopicEmbedPollInterval
			}
			sleeps := w.clock.Sleeps()
			if len(sleeps) != 1 || sleeps[0] != want {
				t.Fatalf("polls=%v want one %s", sleeps, want)
			}
			ctx, cancel := context.WithTimeout(context.Background(), testkit.GatePollDeadline)
			defer cancel()
			if err := wk.Stop(ctx); err != nil {
				t.Fatal(err)
			}
			if w.clock.Sleeping() != 0 {
				t.Fatal("idle poll survived Stop")
			}
		})
	}
	for _, opts := range []worker.TopicEmbedOptions{{}, {Store: tweNew(t).s}, {Embedder: topicModelFake(t)}} {
		if wk, err := worker.NewTopicEmbed(opts); err == nil || wk != nil {
			t.Fatal("missing dependency accepted")
		}
	}
}

func TestTopicEmbedPanicStillCompletesAdmission(t *testing.T) {
	w := tweNew(t)
	w.seed(t, tweOwner(), []string{testkit.TopicAddValueFirst})
	before := testkit.ReadTopicDataSnapshot(t, w.s)
	w.e.hooks(func(context.Context, []string) ([][]float32, error) { panic("backend panic") }, nil)
	func() {
		defer func() {
			if recover() == nil {
				t.Error("backend panic was swallowed")
			}
		}()
		tweRound(t, w.worker(t, w.gate, nil))
	}()
	rec := testkit.ReadGateRecord(t, w.gate)
	if len(rec.Batches) != 1 || rec.Batches[0].Completed.IsZero() {
		t.Fatal("panic retained gate admission")
	}
	if after := testkit.ReadTopicDataSnapshot(t, w.s); !reflect.DeepEqual(before, after) {
		t.Fatal("panic wrote an outcome")
	}
}
