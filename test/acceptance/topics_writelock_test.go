//go:build release

package acceptance

// Scope: SR-16.2's full-scale write-lock hold/spacing and message availability
// proof against real serve/TEI. Seeding/restoration are setup, outside measured
// holds and spacing windows; their deterministic transaction checks still run.
// Results go to the test log for the ticket, never to tracked measurement files.
// This test is serial: lock measurements must not share the machine with other
// timing tests. SR-16.1 latency and individual operation semantics have their
// own tests. See docs/architecture/topics.md and the testkit package comment.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

type topicLockWindow struct {
	name                                          string
	began, ended                                  time.Time
	probe                                         testkit.TopicLockProbeResult
	queries, queryFailures                        int
	queryError                                    error
	workerReplacements, passDeletes, staleDeletes int64
	workerInserts, purgeValues                    int64
	stalePopulationRows                           int64
	noWorker                                      bool
	mergeMove, mergeCompletion                    bool
	compaction, chunks, sweep                     bool
	phaseEnd, reembedChurn                        bool
}

type topicLockCall struct {
	window          string
	op              testkit.TopicOp
	timing          testkit.TopicCallTiming
	staged, refused bool
	inlineDeletes   int64
}

type topicLockRun struct {
	root     *testing.T
	d        *testkit.TopicLockDataset
	h        *testkit.ReleaseHarness
	opts     testkit.ReleaseHarnessOptions
	sessions map[string]*testkit.MCPCallerSession
	windows  []*topicLockWindow
	calls    []topicLockCall
	finished bool
	stopLoad func()
	probe    *testkit.TopicLockProbe
}

// TestTopicsWriteLock_SR162 never calls t.Parallel. Run release timing work
// serially after the release-machine preflight authorized by the caller.
func TestTopicsWriteLock_SR162(t *testing.T) {
	prepared := time.Now()
	d := testkit.NewTopicLockDataset(t) // projection + floor before any creation
	opts, _ := d.Deployment(t)
	r := &topicLockRun{root: t, d: d, opts: opts}
	defer r.finish(t)
	h, err := d.StartServe(t, nil, opts)
	if err != nil {
		t.Fatal(err)
	}
	r.h = h
	d.Track(h)
	d.Build(t, h) // normal first real start records model, then stopped seed
	r.restart(t)
	r.wait(t, "initial fully recorded current-key workload", false)
	d.AssertNoBacklog(t)
	t.Logf("write-lock setup wall=%s initial-current-vectors=%d", time.Since(prepared), d.InitialVectors)
	r.foreground(t)
	r.background(t)
	r.window(t, "final-quiescence", nil, func(t *testing.T, w *topicLockWindow) { r.wait(t, "no work, lease, stage or pass", false) })
	r.finish(t)
}

func (r *topicLockRun) restart(t *testing.T) {
	t.Helper()
	r.closeSessions(t)
	h, err := r.d.StartServe(r.root, r.h, r.opts)
	if err != nil {
		t.Fatal(err)
	}
	r.h = h
	r.d.Track(h)
	r.d.AssertNormalStart(t, h)
	if h.StateDir != r.d.StateDir || testkit.TopicTxLogPath(h.Env) != r.d.TxPath {
		t.Fatal("write-lock restart changed owned state or shared record")
	}
	r.sessions = map[string]*testkit.MCPCallerSession{}
	for _, owner := range testkit.TopicReleaseOwners() {
		ctx, cancel := context.WithTimeout(r.d.Context, testkit.TopicPerfCallTimeout)
		s, err := testkit.DialMCPHTTPCaller(ctx, h.MCPURL, testkit.CallerLiteral(owner))
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		r.sessions[owner] = s
	}
}

func (r *topicLockRun) closeSessions(t *testing.T) {
	for _, s := range r.sessions {
		if err := s.Close(); err != nil {
			t.Errorf("close write-lock session: %v", err)
		}
	}
	r.sessions = nil
}

// Each window owns a probe and a distinct reused-session MCP stream. A first
// successful query is awaited before foreground work; shutdown joins an
// in-flight call instead of cancelling it and disguising a query failure.
func (r *topicLockRun) window(t *testing.T, name string, restart func(*testing.T), work func(*testing.T, *topicLockWindow)) {
	t.Helper()
	if !t.Run(name, func(t *testing.T) {
		w := &topicLockWindow{name: name, began: time.Now()}
		r.windows = append(r.windows, w)
		p, err := testkit.StartTopicLockProbe(r.d.Context, r.d.TopicPerfDataset)
		if err != nil {
			t.Fatal(err)
		}
		r.probe = p
		defer func() {
			if r.stopLoad != nil {
				r.stopLoad()
				r.stopLoad = nil
			}
			w.probe = p.Stop()
			r.probe = nil
			w.ended = time.Now()
			t.Logf("write-lock phase=%s wall=%s %s message-queries=%d failures=%d", name, w.ended.Sub(w.began), w.probe.Summary(), w.queries, w.queryFailures)
		}()
		if restart != nil {
			restart(t)
		}
		r.startLoad(t, w)
		work(t, w)
	}) {
		t.FailNow()
	}
}

func (r *topicLockRun) startLoad(t *testing.T, w *topicLockWindow) {
	t.Helper()
	ctx, cancel := context.WithTimeout(r.d.Context, testkit.TopicPerfCallTimeout)
	s, err := testkit.DialMCPHTTPCaller(ctx, r.h.MCPURL, testkit.CallerLiteral(testkit.TopicReleaseOwners()[testkit.TopicLockChangeOwner]))
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	loop, stop := context.WithCancel(r.d.Context)
	done, ready := make(chan struct{}), make(chan error, 1)
	go func() {
		defer close(done)
		defer func() {
			if err := s.Close(); err != nil {
				w.queryFailures++
				w.queryError = errors.Join(w.queryError, err)
			}
		}()
		first := true
		for loop.Err() == nil {
			call, cancel := context.WithTimeout(r.d.Context, testkit.TopicPerfCallTimeout)
			err := testkit.TopicLockMessageQuery(call, s)
			cancel()
			if err != nil {
				w.queryFailures++
				w.queryError = errors.Join(w.queryError, err)
			} else {
				w.queries++
			}
			if first {
				ready <- err
				first = false
			}
			if err != nil {
				return
			}
		}
	}()
	var once sync.Once
	join := func() { once.Do(stop); <-done }
	r.d.OwnStopWork(join)
	r.stopLoad = join
	select {
	case err := <-ready:
		if err != nil {
			t.Fatalf("message load first query: %v", err)
		}
	case <-r.d.Context.Done():
		t.Fatal("message load never completed first query")
	}
}

func (r *topicLockRun) wait(t *testing.T, what string, holdCleanup bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(r.d.Context, testkit.TopicPerfWait)
	defer cancel()
	var last string
	for {
		counts := testkit.TopicEmbeddingCounts(t, r.d.StateDir)
		state := testkit.TopicEmbeddingSnapshot(t, r.d.StateDir)
		stages := testkit.TopicStageStates(t, r.d.StateDir)
		lease := testkit.TopicLeaseUnexpired(t, r.d.StateDir, time.Now(), store.TopicLeasePeriod)
		kind, cleanup := testkit.TopicCleanupOutstanding(t, r.d.StateDir)
		settled := counts.Pending == 0 && counts.Failed == 0 && counts.AwaitingReembed == 0 && state.Phase == store.TopicPhaseSteady && len(state.ModelList) == 0 && state.StaleVectorModel == "" && len(stages) == 0 && !lease
		if settled && (holdCleanup || !cleanup) {
			return
		}
		last = fmt.Sprintf("counts=%+v phase=%s models=%d stale=%t stages=%d lease=%t cleanup=%t/%s", counts, state.Phase, len(state.ModelList), state.StaleVectorModel != "", len(stages), lease, cleanup, kind)
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %s", what, last)
		case <-time.After(testkit.TopicPerfPoll):
		}
	}
}

func (r *topicLockRun) call(t *testing.T, w *topicLockWindow, owner string, req testkit.TopicRequest, staged bool, refusal string) testkit.TopicResult {
	t.Helper()
	return r.callWithTimeout(t, w, owner, req, staged, refusal, testkit.TopicPerfCallTimeout)
}

func (r *topicLockRun) callWithTimeout(t *testing.T, w *topicLockWindow, owner string, req testkit.TopicRequest, staged bool, refusal string, timeout time.Duration) testkit.TopicResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(r.d.Context, timeout)
	defer cancel()
	res, timing, err := r.sessions[owner].CallTopicTimedWithTimeout(ctx, req, timeout)
	r.calls = append(r.calls, topicLockCall{window: w.name, op: req.Op, timing: timing, staged: staged, refused: refusal != ""})
	if err != nil {
		t.Fatalf("operation=%s: %v", req.Op, err)
	}
	if refusal != "" {
		if !res.Rejected() || res.ErrorText != refusal {
			t.Fatalf("operation=%s tier-7 refusal mismatch: rejected=%t error=%s", req.Op, res.Rejected(), res.ErrorText)
		}
		return res
	}
	if err := testkit.CheckTopicPerfResult(req, res); err != nil {
		t.Fatalf("operation=%s: %v", req.Op, err)
	}
	return res
}

func (r *topicLockRun) shape(t *testing.T, h testkit.TopicLockHandle, values, keys int) {
	t.Helper()
	n, k, _ := r.d.Snapshot(t, h)
	if n != values || k != keys {
		t.Fatalf("scenario premise values=%d keys=%d want values=%d keys=%d", n, k, values, keys)
	}
}

func topicLockKeyRequest(op testkit.TopicOp, h testkit.TopicLockHandle) testkit.TopicRequest {
	return testkit.TopicRequest{Op: op, Key: testkit.TopicKeyArg(h.Key)}
}

func (r *topicLockRun) foreground(t *testing.T) {
	r.window(t, "end-of-chunk-inline-delete", nil, func(t *testing.T, w *topicLockWindow) {
		h := r.d.Handles[testkit.TopicLockEndDelete]
		slots := testkit.TopicVectorSlots(t, r.d.StateDir, h.Owner, h.Number, r.h.TEIModelID)
		if len(slots) != testkit.TopicLockEndValues {
			t.Fatal("end-of-chunk target has wrong vector count")
		}
		for i, slot := range slots {
			if slot.ChunkID != slots[0].ChunkID || slot.Offset != int64(store.TopicChunkSlots-testkit.TopicLockEndValues+i) {
				t.Fatalf("inline delete target vector %d is not at chunk end: %+v", i, slot)
			}
		}
		res := r.call(t, w, h.Owner, topicLockKeyRequest(testkit.TopicOpDelete, h), false, "")
		r.calls[len(r.calls)-1].inlineDeletes = testkit.TopicLockEndValues
		if res.Delete == nil || res.Delete.State != core.TopicStateAbsent {
			t.Fatal("inline delete did not delete every end-slot value")
		}
		r.wait(t, "end-slot delete cleanup", false)
		r.shape(t, h, 0, 0)
	})
	r.window(t, "delete-full-topic", nil, func(t *testing.T, w *topicLockWindow) {
		h := r.d.Handles[testkit.TopicLockDelete]
		r.shape(t, h, testkit.TopicLockValues, testkit.TopicLockMergeOne)
		res := r.call(t, w, h.Owner, topicLockKeyRequest(testkit.TopicOpDelete, h), false, "")
		if res.Delete == nil || res.Delete.State != core.TopicStateAbsent {
			t.Fatal("full delete did not remove the stated workload")
		}
		r.wait(t, "full delete purge and chunk deletion", false)
		r.shape(t, h, 0, 0)
		w.chunks = true
		w.purgeValues = int64(testkit.TopicLockValues)
	})
	for _, scenario := range []testkit.TopicLockScenario{testkit.TopicLockMergeIntoSmall, testkit.TopicLockMergeIntoLarge} {
		r.window(t, fmt.Sprintf("merge-direction-%d", scenario), nil, func(t *testing.T, w *topicLockWindow) {
			h := r.d.Handles[scenario]
			into, from := testkit.TopicLockMergeOne, testkit.TopicLockMergeMany
			if scenario == testkit.TopicLockMergeIntoLarge {
				into, from = from, into
			}
			r.shape(t, h, into, testkit.TopicLockMergeOne)
			other := h
			other.Key = h.OtherKey
			r.shape(t, other, from, testkit.TopicLockMergeOne)
			if scenario == testkit.TopicLockMergeIntoSmall {
				r.d.HoldCleanup(t)
			}
			req := testkit.TopicRequest{Op: testkit.TopicOpMerge, IntoKey: testkit.TopicKeyArg(h.Key), FromKey: testkit.TopicKeyArg(h.OtherKey)}
			res := r.call(t, w, h.Owner, req, scenario == testkit.TopicLockMergeIntoSmall, "")
			if res.Merge == nil {
				t.Fatal("merge did not physically move the disjoint source population")
			}
			keys := testkit.TopicLockMergeOne + testkit.TopicLockMergeOne
			if scenario == testkit.TopicLockMergeIntoSmall {
				// A subsequent real merge must complete the outstanding 24,999
				// row move through foreground merge_completion batches. Its one
				// duplicate value collapses, preserving the full live count.
				completion := r.d.Handles[testkit.TopicLockMergeCompletion]
				r.shape(t, completion, testkit.TopicLockMergeOne, testkit.TopicLockMergeOne)
				next := testkit.TopicRequest{Op: testkit.TopicOpMerge, IntoKey: testkit.TopicKeyArg(h.Key), FromKey: testkit.TopicKeyArg(completion.Key)}
				done := r.callWithTimeout(t, w, h.Owner, next, false, "", testkit.TopicLockMergeCompletionCallTimeout)
				if done.Merge == nil {
					t.Fatal("foreground completion trigger changed the full population")
				}
				keys += testkit.TopicLockMergeOne
				w.mergeCompletion = true
				testkit.ReleaseTopicCleanupHold(t, r.d.CleanupGate)
			}
			r.wait(t, "merge move completion and current-key vectors", false)
			r.shape(t, h, testkit.TopicLockValues, keys)
			_, _, a := r.d.Snapshot(t, h)
			_, _, b := r.d.Snapshot(t, other)
			if a != b {
				t.Fatal("merged source does not resolve to the surviving Topic")
			}
			w.mergeMove = true
		})
	}
	r.window(t, "one-alias-on-full-topic", nil, func(t *testing.T, w *topicLockWindow) {
		h := r.d.Handles[testkit.TopicLockAlias]
		r.shape(t, h, testkit.TopicLockValues, testkit.TopicLockMergeOne)
		req := topicLockKeyRequest(testkit.TopicOpAliasAdd, h)
		req.Aliases = []string{testkit.TopicPerfExtraAlias}
		r.call(t, w, h.Owner, req, false, "")
		r.wait(t, "full alias-add key replacement", false)
		r.shape(t, h, testkit.TopicLockValues, testkit.TopicLockMergeOne+testkit.TopicLockMergeOne)
		req.Op = testkit.TopicOpAliasRemove
		r.call(t, w, h.Owner, req, false, "")
		r.wait(t, "full alias-remove key replacement", false)
		r.shape(t, h, testkit.TopicLockValues, testkit.TopicLockMergeOne)
	})
	r.window(t, "maximum-key-alias-add", nil, func(t *testing.T, w *topicLockWindow) {
		h := r.d.Handles[testkit.TopicLockMaxKeys]
		f := testkit.TopicAliasFullSetOf()
		r.shape(t, h, len(f.Value), testkit.TopicLockMergeOne)
		req := topicLockKeyRequest(testkit.TopicOpAliasAdd, h)
		req.Aliases = f.Aliases
		r.call(t, w, h.Owner, req, false, core.TopicAliasesOverItemLimitError(int64(len(req.Aliases))).Error())
		r.shape(t, h, len(f.Value), testkit.TopicLockMergeOne)
		for _, batch := range f.Batches {
			req.Aliases = batch
			r.call(t, w, h.Owner, req, false, "")
		}
		r.wait(t, "maximum-key vector replacement", false)
		r.shape(t, h, testkit.TopicLockMergeOne, len(f.Keys))
	})
	r.window(t, "bulk-alias-tier-seven-refusal", nil, func(t *testing.T, w *topicLockWindow) {
		h := r.d.Handles[testkit.TopicLockMaxKeys]
		req := topicLockKeyRequest(testkit.TopicOpAliasAdd, h)
		req.Aliases = testkit.TopicLockBulkAliases()
		if len(req.Aliases) != testkit.TopicLockAliasCount {
			t.Fatal("bulk alias premise was reduced")
		}
		r.call(t, w, h.Owner, req, false, testkit.TopicLockAliasRefusal())
		r.wait(t, "count refusal leaves no lease", false)
		r.shape(t, h, testkit.TopicLockMergeOne, len(testkit.TopicAliasFullSetOf().Keys))
	})
	r.window(t, "bulk-alias-bounded-remove", nil, func(t *testing.T, w *topicLockWindow) {
		h := r.d.Handles[testkit.TopicLockMaxKeys]
		req := topicLockKeyRequest(testkit.TopicOpAliasRemove, h)
		req.Aliases = testkit.TopicLockRemoveAliases()
		r.call(t, w, h.Owner, req, false, core.TopicAliasesOverItemLimitError(int64(len(req.Aliases))).Error())
		r.shape(t, h, testkit.TopicLockMergeOne, len(testkit.TopicAliasFullSetOf().Keys))
		removed := 0
		for _, batch := range testkit.TopicAliasFullSetOf().Batches {
			req.Aliases = batch
			res := r.call(t, w, h.Owner, req, false, "")
			if res.AliasRemove == nil || countTopicLockOutcome(res.AliasRemove.Outcomes, core.TopicOutcomeNotSet) != len(batch) {
				t.Fatal("bounded remove did not remove every supplied alias")
			}
			removed += len(batch)
		}
		if removed != len(testkit.TopicAliasFullSetOf().Aliases) {
			t.Fatal("bounded removal lost aliases")
		}

		r.wait(t, "bulk alias removal current-key vector", false)
		r.shape(t, h, testkit.TopicLockMergeOne, testkit.TopicLockMergeOne)
	})
	for _, scenario := range []testkit.TopicLockScenario{testkit.TopicLockInlineAdd, testkit.TopicLockStagedAdd} {
		r.window(t, fmt.Sprintf("add-payload-%d", scenario), nil, func(t *testing.T, w *topicLockWindow) {
			h := r.d.Handles[scenario]
			values := testkit.TopicLockValuesOf(scenario)
			req := topicLockKeyRequest(testkit.TopicOpAdd, h)
			req.Values = values
			if scenario == testkit.TopicLockStagedAdd {
				r.call(t, w, h.Owner, req, false, core.TopicValuesOverItemLimitError(int64(len(values))).Error())
				r.shape(t, h, 0, 0)
			}
			for _, batch := range testkit.TopicValueBatches(testkit.TopicAddBytes(values...)) {
				req.Values = testkit.TopicItemStrings(batch)
				res := r.call(t, w, h.Owner, req, false, "")
				if res.Add == nil || countTopicLockOutcome(res.Add.Outcomes, core.TopicOutcomeStored) != len(batch) {
					t.Fatal("bounded add lost values")
				}
			}

			r.wait(t, "every added value embedded", false)
			r.shape(t, h, len(values), testkit.TopicLockMergeOne)
			w.workerInserts = int64(len(values))
		})
	}
	r.window(t, "full-bounded-remove", nil, func(t *testing.T, w *topicLockWindow) {
		h := r.d.Handles[testkit.TopicLockStagedAdd]
		req := topicLockKeyRequest(testkit.TopicOpRemove, h)
		req.Values = testkit.TopicLockValuesOf(testkit.TopicLockStagedAdd)
		r.call(t, w, h.Owner, req, false, core.TopicValuesOverItemLimitError(int64(len(req.Values))).Error())
		r.shape(t, h, testkit.TopicLockValues, testkit.TopicLockMergeOne)
		removed := 0
		for _, batch := range testkit.TopicValueBatches(testkit.TopicAddBytes(req.Values...)) {
			req.Values = testkit.TopicItemStrings(batch)
			res := r.call(t, w, h.Owner, req, false, "")
			if res.Remove == nil || countTopicLockOutcome(res.Remove.Outcomes, core.TopicOutcomeNotStored) != len(batch) {
				t.Fatal("bounded full removal lost values")
			}
			removed += len(batch)
		}
		if removed != testkit.TopicLockValues {
			t.Fatal("full-scale removal did not delete its Topic")
		}

		r.wait(t, "bounded removes physical cleanup", false)
		r.shape(t, h, 0, 0)
		w.purgeValues = int64(testkit.TopicLockValues)
	})
	r.window(t, "killed-cli-expired-lease-sweep", nil, r.killedCLI)
	r.window(t, "permitted-read-bound-add-remove", nil, func(t *testing.T, w *topicLockWindow) {
		h := r.d.Handles[testkit.TopicLockKilledAdd]
		values := testkit.TopicLockValuesOf(testkit.TopicLockKilledAdd)[:testkit.TopicReadBoundMutationValues]
		req := topicLockKeyRequest(testkit.TopicOpAdd, h)
		req.Values = values
		added := r.call(t, w, h.Owner, req, true, "")
		if added.Add == nil || countTopicLockOutcome(added.Add.Outcomes, core.TopicOutcomeStored) != len(values) {
			t.Fatal("read-bound add was not a real mutation")
		}
		r.wait(t, "read-bound values embedded", false)
		r.shape(t, h, h.Values+len(values), testkit.TopicLockMergeOne)
		req.Op = testkit.TopicOpRemove
		removed := r.call(t, w, h.Owner, req, true, "")
		if removed.Remove == nil || countTopicLockOutcome(removed.Remove.Outcomes, core.TopicOutcomeNotStored) != len(values) {
			t.Fatal("read-bound remove was not a real mutation")
		}
		r.wait(t, "read-bound remove cleanup", false)
		r.shape(t, h, h.Values, testkit.TopicLockMergeOne)
		w.workerInserts = int64(len(values))
		w.purgeValues = int64(len(values))
	})
	r.window(t, "permitted-read-bound-alias-check", func(t *testing.T) {
		r.closeSessions(t)
		r.d.HoldCleanup(t)
		h := r.d.Handles[testkit.TopicLockMaxKeys]
		r.d.WithStoppedStore(t, r.h, func(ctx context.Context, s *store.Store, _ core.Deployment) {
			testkit.SeedTopicAliasReadBound(t, s, h.Owner, h.Key, testkit.TopicAliasFullSetOf().Value)
		})
		r.restart(t)
	}, func(t *testing.T, w *topicLockWindow) {
		h := r.d.Handles[testkit.TopicLockMaxKeys]
		req := topicLockKeyRequest(testkit.TopicOpAliasAdd, h)
		req.Aliases = []string{testkit.TopicPerfExtraAlias}
		res := r.call(t, w, h.Owner, req, true, "")
		if res.AliasAdd == nil || countTopicLockOutcome(res.AliasAdd.Outcomes, core.TopicOutcomeSet) != len(req.Aliases) {
			t.Fatal("read-bound alias check did not publish its new key")
		}
		testkit.ReleaseTopicCleanupHold(t, r.d.CleanupGate)
		r.wait(t, "read-bound alias cleanup and embedding", false)
		req.Op = testkit.TopicOpAliasRemove
		r.call(t, w, h.Owner, req, false, "")
		r.wait(t, "read-bound alias restoration", false)
		r.shape(t, h, testkit.TopicLockMergeOne, testkit.TopicLockMergeOne)
		w.workerReplacements = 2 * int64(testkit.TopicLockMergeOne)
	})

}

func countTopicLockOutcome(out []string, want string) int {
	n := 0
	for _, s := range out {
		if s == want {
			n++
		}
	}
	return n
}

func (r *topicLockRun) killedCLI(t *testing.T, w *topicLockWindow) {
	h := r.d.Handles[testkit.TopicLockKilledAdd]
	checkpoint, err := testkit.NewTopicLockRecordCursor(r.d)
	if err != nil {
		t.Fatal(err)
	}
	defer checkpoint.Close()
	req := topicLockKeyRequest(testkit.TopicOpAdd, h)
	req.Values = testkit.TopicLockValuesOf(testkit.TopicLockKilledAdd)[:testkit.TopicReadBoundMutationValues]
	req.Input = testkit.TopicInput{Mode: testkit.TopicInputStdin, Items: req.Values}
	req.Values = nil
	pause := r.d.PauseFile()
	env := testkit.TopicPauseEnv(pause, testkit.TopicBulkKilledLeasePeriod) // TTL on CLI ONLY
	proc := r.d.StartCLI(r.root, r.h.ServeHarness, req, testkit.CallerLiteral(h.Owner), env)
	testkit.WaitTopicCondition(t, "all killed CLI staging batches committed before the publish gate", func() (bool, string) {
		if err := checkpoint.Poll(); err != nil {
			t.Fatal(err)
		}
		return checkpoint.StagedValues == int64(testkit.TopicReadBoundMutationValues) && checkpoint.Renewals > 0 && testkit.TopicStagedWrite(t, r.d.StateDir), fmt.Sprintf("staged-values=%d exited=%t", checkpoint.StagedValues, proc.Exited())
	})
	var stage int64
	for _, s := range testkit.TopicStageStates(t, r.d.StateDir) {
		if s.State == store.TopicStageStaging {
			stage = s.StageID
		}
	}
	if stage == 0 {
		t.Fatal("killed CLI stage not observed")
	}
	proc.Kill(t)
	if !testkit.TopicLeaseUnexpired(t, r.d.StateDir, time.Now(), testkit.TopicBulkKilledLeasePeriod) {
		t.Fatal("killed CLI lease was not observed unexpired")
	}
	testkit.WaitTopicCondition(t, "killed CLI lease expires", func() (bool, string) {
		return !testkit.TopicLeaseUnexpired(t, r.d.StateDir, time.Now(), testkit.TopicBulkKilledLeasePeriod), "lease remains unexpired"
	})
	// No later foreground Topic write runs until the resident sweep has done
	// the abandonment and cleanup has removed that exact stage and its rows.
	ctx, cancel := context.WithTimeout(r.d.Context, testkit.TopicPerfWait)
	defer cancel()
	for {
		if err := checkpoint.Poll(); err != nil {
			t.Fatal(err)
		}
		present := false
		for _, s := range testkit.TopicStageStates(t, r.d.StateDir) {
			present = present || s.StageID == stage
		}
		_, cleanup := testkit.TopicCleanupOutstandingForOwner(t, r.d.StateDir, h.Owner)
		if checkpoint.Sweeps > 0 && !present && !cleanup {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("sweep did not abandon/reclaim killed stage: sweep=%d stage-present=%t cleanup=%t", checkpoint.Sweeps, present, cleanup)
		case <-time.After(testkit.TopicPerfPoll):
		}
	}
	r.shape(t, h, h.Values, testkit.TopicLockMergeOne)
	w.sweep = true
	w.purgeValues = int64(testkit.TopicReadBoundMutationValues)
}

func (r *topicLockRun) background(t *testing.T) {
	owner := r.d.Plan.Owners[testkit.TopicLockChangeOwner]
	for round := 0; round < testkit.TopicLockRounds; round++ {
		r.window(t, fmt.Sprintf("key-change-round-%d", round), nil, func(t *testing.T, w *topicLockWindow) {
			for ti, topic := range owner.Topics {
				req := testkit.TopicRequest{Op: testkit.TopicOpAliasAdd, Key: testkit.TopicKeyArg(topic.Key), Aliases: []string{testkit.TopicLockRoundAlias(ti, round)}}
				r.call(t, w, owner.Owner, req, false, "")
			}
			r.wait(t, "all owner key-change vectors replaced and reclaimed", false)
			w.workerReplacements = int64(testkit.TopicLockValues)
			w.reembedChurn = true
		})
	}
	r.window(t, "three-in-four-value-removal", nil, func(t *testing.T, w *topicLockWindow) {
		owner := r.d.Plan.Owners[testkit.TopicLockRemovalOwner]
		remaining := 0
		for ti, topic := range owner.Topics {
			var remove []string
			values := topic.Values()
			for i, value := range values {
				if testkit.TopicVectorSpaceRemoveIndex(ti*testkit.TopicPerfValuesPerTopic + i) {
					remove = append(remove, value)
				} else {
					remaining++
				}
			}
			req := testkit.TopicRequest{Op: testkit.TopicOpRemove, Key: testkit.TopicKeyArg(topic.Key), Values: remove}
			res := r.call(t, w, owner.Owner, req, false, "")
			if res.Remove == nil || countTopicLockOutcome(res.Remove.Outcomes, core.TopicOutcomeNotStored) != len(remove) {
				t.Fatal("three-in-four remove omitted values")
			}
		}
		r.wait(t, "three-in-four removal purge and compaction", false)
		s, err := store.OpenReadOnly(r.d.StateDir)
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()
		st, err := s.ReadTopicOwnerStatus(r.d.Context, owner.Owner)
		if err != nil || st.Usage.ValuesUsed != int64(remaining) || remaining != testkit.TopicLockValues/testkit.TopicVectorSpaceRemovalStride {
			t.Fatalf("three-in-four remainder=%d usage=%+v: %v", remaining, st, err)
		}
		w.compaction = true
	})
	// Full current population is restored while stopped, then old rows are
	// reclaimed before either independent 175k+175k deletion-pass premise.
	r.closeSessions(t)
	r.d.RestoreBase(t, r.h)
	r.restart(t)
	r.window(t, "restore-full-pass-population", nil, func(t *testing.T, w *topicLockWindow) {
		r.wait(t, "restored full live population and cleanup", false)
		if n := testkit.TopicVectorCount(t, r.d.StateDir, r.h.TEIModelID); n != testkit.TopicPerfTotalValues {
			t.Fatalf("pass current vectors=%d", n)
		}
	})
	for _, phaseEnd := range []bool{true, false} {
		r.closeSessions(t)
		r.d.SeedPass(t, r.h, phaseEnd, false)
		name := "steady-start-deletion-pass"
		if phaseEnd {
			name = "phase-end-deletion-pass"
		}
		r.window(t, name, r.restart, func(t *testing.T, w *topicLockWindow) {
			if r.d.PassStartVectors != testkit.TopicPerfTotalValues+testkit.TopicPerfTotalValues {
				t.Fatal("deletion pass did not start at exact current+replaced scale")
			}
			r.wait(t, "full replaced-model deletion pass and empty chunks", false)
			if n := testkit.TopicVectorCount(t, r.d.StateDir, testkit.UpgradeFakeModelIDAlpha); n != 0 {
				t.Fatalf("replaced vectors remain=%d", n)
			}
			if err := testkit.CheckTopicChunkBound(testkit.TopicVectorPartitions(t, r.d.StateDir, ""), testkit.UpgradeFakeModelIDAlpha); err != nil {
				t.Error(err)
			}
			w.passDeletes = testkit.TopicPerfTotalValues
			w.noWorker = true
			w.chunks = true
			w.phaseEnd = phaseEnd
		})
	}
	// Hold cleanup before creating non-live stale rows. The current-model
	// stale pass must delete all 175k extras itself, with no embeddings.
	r.closeSessions(t)
	r.d.HoldCleanup(t)
	r.d.SeedPass(t, r.h, false, true)
	r.window(t, "stale-current-model-pass", r.restart, func(t *testing.T, w *topicLockWindow) {
		if r.d.StaleValues != testkit.TopicPerfTotalValues || r.d.PassStartVectors != testkit.TopicPerfTotalValues+testkit.TopicPerfTotalValues {
			t.Fatal("stale pass population reduced")
		}
		r.wait(t, "stale pass covers all held rows and clears note", true)
		if n := testkit.TopicVectorCount(t, r.d.StateDir, r.h.TEIModelID); n != testkit.TopicPerfTotalValues {
			t.Fatalf("stale pass retained/deleted wrong current vectors=%d", n)
		}
		r.d.AssertNoBacklog(t)
		if _, yes := testkit.TopicCleanupOutstanding(t, r.d.StateDir); !yes {
			t.Fatal("stale fixture rows were reclaimed before the pass covered them")
		}
		testkit.ReleaseTopicCleanupHold(t, r.d.CleanupGate)
		r.wait(t, "stale row cleanup and final chunk bounds", false)
		w.staleDeletes = testkit.TopicPerfTotalValues
		w.stalePopulationRows = testkit.TopicPerfTotalValues + testkit.TopicPerfTotalValues
		w.noWorker = true
	})
}

func (r *topicLockRun) finish(t *testing.T) {
	t.Helper()
	if r.finished || r.h == nil {
		return
	}
	r.finished = true
	if r.stopLoad != nil {
		r.stopLoad()
		r.stopLoad = nil
	}
	if r.probe != nil {
		r.probe.Stop()
		r.probe = nil
	}
	r.closeSessions(t)
	if err := r.d.Stop(); err != nil {
		t.Errorf("joined write-lock shutdown: %v", err)
	}
	// Every check below is evaluated and logged before the test returns its
	// failure, so one missing kind/limit/count cannot hide another result.
	recs, err := r.d.Records()
	if err != nil {
		t.Errorf("complete joined records: %v", err)
	}
	gates, gateErr := r.d.GateRecords()
	if gateErr != nil {
		t.Errorf("complete joined gate records: %v", gateErr)
	}
	for _, w := range r.windows {
		if w.noWorker {
			inputs := testkit.TopicLockEmbeddingInputs(gates, w.began, w.ended)
			t.Logf("write-lock phase=%s actual Topic embedding inputs=%d required=0", w.name, inputs)
			if inputs != 0 {
				t.Errorf("phase=%s sent unexpected Topic embeddings=%d", w.name, inputs)
			}
		}
	}
	for _, check := range []struct {
		name string
		err  error
	}{{"all deterministic limits", testkit.CheckTopicTxLimits(recs)}, {"all cross-process recorded-END spacing", testkit.CheckTopicTxSpacing(recs)}} {
		t.Logf("write-lock check=%s result=%v", check.name, check.err)
		if check.err != nil {
			t.Error(check.err)
		}
	}
	measured := func(rec store.TopicTxStats) bool {
		for _, w := range r.windows {
			if !w.ended.IsZero() && rec.Began.Before(w.ended) && !rec.Ended.Before(w.began) {
				return true
			}
		}
		return false
	}
	maxima := map[store.TopicTxKind]time.Duration{}
	kinds := map[store.TopicTxKind]int{}
	var measuredRecords []store.TopicTxStats
	var previous *store.TopicTxStats
	var minimum, commitMinimum time.Duration
	for _, rec := range recs {
		if rec.ReadOnly && rec.ValueRowsRead > r.d.BackgroundReadCeiling {
			t.Errorf("readonly kind=%s raw rows=%d exceeds largest stored-owner population=%d", rec.Kind, rec.ValueRowsRead, r.d.BackgroundReadCeiling)
		}
		if rec.Kind != store.TopicTxSeeding && measured(rec) {
			measuredRecords = append(measuredRecords, rec)
			maxima[rec.Kind] = max(maxima[rec.Kind], rec.LockHold)
			if rec.Committed && topicLockChanged(rec) {
				kinds[rec.Kind]++
			}
		}
		if rec.Batch && rec.Committed && !rec.EarlyAttempt && !rec.SpacingEnd.IsZero() {
			if previous != nil && measured(rec) {
				gap := rec.Began.Sub(previous.SpacingEnd)
				if minimum == 0 || gap < minimum {
					minimum = gap
				}
				commitGap := rec.Began.Sub(previous.Ended)
				if commitMinimum == 0 || commitGap < commitMinimum {
					commitMinimum = commitGap
				}
			}
			copy := rec
			previous = &copy
		}
	}
	if err := testkit.CheckTopicTxHolds(measuredRecords); err != nil {
		t.Error(err)
	}
	ordered := make([]store.TopicTxKind, 0, len(maxima))
	for kind := range maxima {
		ordered = append(ordered, kind)
	}
	slices.Sort(ordered)
	for _, kind := range ordered {
		t.Logf("write-lock kind=%s maximum-hold=%s limit=%s changed-commits=%d", kind, maxima[kind], store.TopicHoldLimit, kinds[kind])
	}
	for _, kind := range []store.TopicTxKind{store.TopicTxLease, store.TopicTxStaging, store.TopicTxRenewal, store.TopicTxPublish, store.TopicTxVisibleCommit, store.TopicTxMergeEnd, store.TopicTxCleanup, store.TopicTxChunkDeletion, store.TopicTxCompaction, store.TopicTxLeaseSweep, store.TopicTxWorker, store.TopicTxVectorPass, store.TopicTxStalePass, store.TopicTxPhaseEnd} {
		t.Logf("write-lock required-kind=%s count=%d", kind, kinds[kind])
		if kinds[kind] == 0 {
			t.Errorf("required changed transaction kind missing: %s", kind)
		}
	}
	t.Logf("write-lock minimum recorded-END gap=%s minimum commit gap=%s required=%s", minimum, commitMinimum, store.TopicBatchSpacing)
	if minimum < store.TopicBatchSpacing {
		t.Errorf("measured batch recorded-END spacing=%s below %s", minimum, store.TopicBatchSpacing)
	}
	r.checkWindows(t, recs)
	r.checkCalls(t, recs)
	ctx, cancel := context.WithTimeout(context.Background(), testkit.ProbeBackstopTimeout)
	defer cancel()
	rows, err := testkit.ReadQueryLogStateDir(ctx, r.d.StateDir)
	if err != nil {
		t.Errorf("final query-log read: %v", err)
	}
	probeRows, messageRows, refusedRows := 0, 0, 0
	for _, row := range rows {
		if row.Operation.Valid {
			continue
		}
		if row.Text.String == testkit.TopicLockProbeText && row.Surface == core.SurfaceDirect {
			probeRows++
			if row.Refused {
				refusedRows++
			}
		}
		if row.Text.String == testkit.TopicLockMessageText && row.Intent.String == testkit.TopicLockMessageIntent && row.Surface == core.SurfaceMCP {
			messageRows++
			if row.Refused {
				refusedRows++
			}
		}
	}
	queryCount := 0
	var probeResults []testkit.TopicLockProbeResult
	for _, w := range r.windows {
		probeResults = append(probeResults, w.probe)
		queryCount += w.queries
	}
	probeSummary := testkit.MergeTopicLockProbeResults(probeResults...)
	probeCount := probeSummary.Succeeded
	t.Logf("write-lock complete run: %s message-queries=%d minimum-recorded-END-gap=%s", probeSummary.Summary(), queryCount, minimum)
	t.Logf("write-lock final rows: probe=%d succeeded=%d message=%d completed=%d refused=%d", probeRows, probeCount, messageRows, queryCount, refusedRows)
	if probeRows != probeCount || messageRows != queryCount || refusedRows != 0 {
		t.Errorf("query/probe log premise mismatch")
	}
	state, stateErr := r.d.FinalState(ctx)
	t.Logf("write-lock final quiescence counts=%+v stages=%d lease=%t row-work=%t vector-work=%t missing-vectors=%d result=%v", state.Counts, state.Stages, state.Lease, state.RowWork, state.VectorWork, state.MissingVectors, stateErr)
	if stateErr != nil {
		t.Error(stateErr)
	}
	parts := state.Partitions
	for i, p := range parts {
		err := testkit.CheckTopicChunkBound([]store.TopicVectorPartitionState{p})
		if p.ValidVectors == 0 && p.Chunks != testkit.TopicLockMergeOne {
			err = errors.Join(err, fmt.Errorf("empty partition must retain one chunk"))
		}
		t.Logf("write-lock partition=%d chunks=%d slots=%d valid=%d result=%v", i, p.Chunks, p.Slots, p.ValidVectors, err)
		if err != nil {
			t.Error(err)
		}
	}
	if err := testkit.CheckTopicChunkBound(parts, testkit.UpgradeFakeModelIDAlpha); err != nil {
		t.Error(err)
	}
}

func topicLockChanged(rec store.TopicTxStats) bool {
	for _, st := range rec.Statements {
		if st.Rows > 0 && (st.Table != store.TopicTableBookkeeping || st.Bookkeeping != store.TopicBookBatchSpacing) {
			return true
		}
	}
	return false
}

func (r *topicLockRun) checkWindows(t *testing.T, recs []store.TopicTxStats) {
	churnCompactions, churnChunks := 0, 0
	for _, w := range r.windows {
		kinds := map[store.TopicTxKind]int{}
		var replacements, passDeletes, staleDeletes, inserts, staleRowsRead int64
		purged := testkit.TopicWindowPurgedValues(recs, w.began, w.ended)
		mergeMove := false
		for _, rec := range recs {
			if rec.Began.Before(w.began) || rec.Ended.After(w.ended) || !rec.Committed || !topicLockChanged(rec) {
				continue
			}
			kinds[rec.Kind]++
			if rec.Kind == store.TopicTxWorker {
				replacements += rec.VectorsRemoved
				for _, st := range rec.Statements {
					if st.Table == store.TopicTableVectors && st.Kind == store.TopicStmtInsert {
						inserts += st.Rows
					}
				}
			}
			if rec.Kind == store.TopicTxVectorPass {
				passDeletes += rec.VectorsRemoved
			}
			if rec.Kind == store.TopicTxStalePass {
				staleDeletes += rec.VectorsRemoved
				staleRowsRead += rec.ValueRowsRead
			}
			mergeMove = mergeMove || (rec.MergeWork && rec.Rows(store.TopicTableValues) > 0)
		}
		t.Logf("write-lock phase=%s kinds=%v worker-replaced=%d worker-inserted=%d purged=%d old-model-deleted=%d stale-deleted=%d stale-population-rows=%d stale-raw-rows-read=%d message-error=%v", w.name, kinds, replacements, inserts, purged, passDeletes, staleDeletes, w.stalePopulationRows, staleRowsRead, w.queryError)
		if w.reembedChurn {
			churnCompactions += kinds[store.TopicTxCompaction]
			churnChunks += kinds[store.TopicTxChunkDeletion]
		}
		if w.probe.Attempted == 0 || w.probe.Failed != 0 || len(w.probe.Failures) != 0 || w.queries == 0 || w.queryFailures != 0 {
			t.Errorf("phase=%s probe/message activity or success premise failed: %s queries=%d failures=%d", w.name, w.probe.Summary(), w.queries, w.queryFailures)
		}
		if w.workerReplacements > 0 && replacements != w.workerReplacements {
			t.Errorf("phase=%s replaced=%d want=%d", w.name, replacements, w.workerReplacements)
		}
		if w.workerInserts > 0 && inserts != w.workerInserts {
			t.Errorf("phase=%s worker inserted=%d want=%d", w.name, inserts, w.workerInserts)
		}
		if w.purgeValues > 0 && purged != w.purgeValues {
			t.Errorf("phase=%s purged values=%d want=%d", w.name, purged, w.purgeValues)
		}
		if w.passDeletes > 0 && passDeletes != w.passDeletes {
			t.Errorf("phase=%s replaced-model deleted=%d want=%d", w.name, passDeletes, w.passDeletes)
		}
		if w.staleDeletes > 0 && staleDeletes != w.staleDeletes {
			t.Errorf("phase=%s stale deleted=%d want=%d", w.name, staleDeletes, w.staleDeletes)
		}
		// The pass may stop after prefetching its bounded value batch and
		// re-read the uncompleted suffix on continuation. Raw work must cover
		// the full held population; exact removals and pass completion above
		// establish its outcome. Each transaction retains its strict read bound.
		if w.stalePopulationRows > 0 && staleRowsRead < w.stalePopulationRows {
			t.Errorf("phase=%s stale raw rows read=%d below held population=%d", w.name, staleRowsRead, w.stalePopulationRows)
		}
		if w.noWorker && kinds[store.TopicTxWorker] != 0 {
			t.Errorf("phase=%s unexpectedly embedded values", w.name)
		}
		if w.mergeMove && !mergeMove {
			t.Errorf("phase=%s lacks physical merge moves", w.name)
		}
		if w.sweep {
			if kinds[store.TopicTxLease] == 0 || kinds[store.TopicTxStaging] == 0 || kinds[store.TopicTxRenewal] == 0 || kinds[store.TopicTxRelease] != 0 || kinds[store.TopicTxPublish] != 0 || kinds[store.TopicTxVisibleCommit] != 0 {
				t.Errorf("phase=%s killed holder was not renewed/abandoned exclusively through sweep: %v", w.name, kinds)
			}
		}
		for _, condition := range []struct {
			needed bool
			kind   store.TopicTxKind
		}{{w.mergeCompletion, store.TopicTxMergeEnd}, {w.compaction, store.TopicTxCompaction}, {w.chunks, store.TopicTxChunkDeletion}, {w.sweep, store.TopicTxLeaseSweep}, {w.phaseEnd, store.TopicTxPhaseEnd}} {
			if condition.needed && kinds[condition.kind] == 0 {
				t.Errorf("phase=%s lacks required work %s", w.name, condition.kind)
			}
		}
	}
	t.Logf("write-lock four-round churn compactions=%d chunk-deletions=%d", churnCompactions, churnChunks)
	if churnCompactions == 0 || churnChunks == 0 {
		t.Errorf("four-round re-embedding churn lacks compaction or chunk deletion")
	}
}

func (r *topicLockRun) checkCalls(t *testing.T, recs []store.TopicTxStats) {
	for i, call := range r.calls {
		kinds := map[store.TopicTxKind]int{}
		var inlineDeletes int64
		for _, rec := range recs {
			if rec.Committed && !rec.Began.Before(call.timing.Began) && !rec.Ended.After(call.timing.Ended) {
				kinds[rec.Kind]++
				if rec.Kind == store.TopicTxVisibleCommit || rec.Kind == store.TopicTxPublish {
					inlineDeletes += rec.VectorsRemoved
				}
			}
		}
		var err error
		if call.inlineDeletes > 0 && inlineDeletes != call.inlineDeletes {
			err = fmt.Errorf("inline vector deletes=%d want=%d", inlineDeletes, call.inlineDeletes)
		}
		if call.refused {
			if kinds[store.TopicTxVisibleCommit] != 0 || kinds[store.TopicTxLease] != 0 || kinds[store.TopicTxPublish] != 0 || kinds[store.TopicTxStaging] != 0 {
				err = errors.New("count-refused call mutated or took a lease")
			}
		} else if call.staged {
			if kinds[store.TopicTxLease] == 0 {
				err = errors.New("staged call took no lease")
			}
			if !call.refused && (kinds[store.TopicTxPublish] == 0 || (call.op != testkit.TopicOpAliasAdd && kinds[store.TopicTxStaging] == 0)) {
				err = errors.Join(err, errors.New("staged call lacks required staging/publish"))
			}
			if call.refused && (kinds[store.TopicTxPublish] != 0 || kinds[store.TopicTxVisibleCommit] != 0) {
				err = errors.Join(err, errors.New("refused call published"))
			}
		} else if kinds[store.TopicTxVisibleCommit] != testkit.TopicLockMergeOne || kinds[store.TopicTxLease] != 0 || kinds[store.TopicTxPublish] != 0 {
			err = errors.New("single-transaction call used the wrong route")
		}
		t.Logf("write-lock call=%d phase=%s operation=%s staged=%t refused=%t route=%v inline-deletes=%d required-inline-deletes=%d result=%v", i, call.window, call.op, call.staged, call.refused, kinds, inlineDeletes, call.inlineDeletes, err)
		if err != nil {
			t.Errorf("phase=%s operation=%s: %v", call.window, call.op, err)
		}
	}
}
