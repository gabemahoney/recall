//go:build release

package acceptance

// Scope: full-workload MCP latency and per-operation hold proof.
// Release only, serial on the shared real query embedder. One dataset owns its
// exact temporary directory and interrupt/failure cleanup; all phases reuse it.
// No measured figure is persisted. See docs/architecture/topics.md and the
// testkit package comment for workload, ownership and transaction contracts.

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/testkit"
)

type topicPerfRun struct {
	root         *testing.T
	d            *testkit.TopicPerfDataset
	h            *testkit.ReleaseHarness
	opts         testkit.ReleaseHarnessOptions
	admin        testkit.SurfaceCaller
	owners       []*testkit.MCPCallerSession
	adminSession *testkit.MCPCallerSession
	samples      []testkit.TopicPerfSample
	paths        []string
	finished     bool
}

// TestTopicsPerf_FullWorkload never calls t.Parallel: both Topic performance tests
// and all other release timing work must use the shared embedder serially.
func TestTopicsPerf_FullWorkload(t *testing.T) {
	d := testkit.NewTopicPerfDataset(t) // endpoint/disk preflight before fixtures
	opts, admin := d.Deployment(t)
	r := &topicPerfRun{root: t, d: d, opts: opts, admin: admin}
	defer r.finish(t) // reads final complete transaction logs even on failure
	r.phase(t, "prepare-full-workload", func(t *testing.T) {
		h, err := testkit.StartReleaseServe(r.root, opts)
		if err != nil {
			t.Fatal(err)
		}
		r.h = h
		d.Track(h)
		r.rememberLog(t)
		d.Build(t, h) // first REAL start records model; stopped build never does
		r.restart(t)
		d.WaitSettled(t, true)
		d.AssertShape(t, r.h, false)
	})
	r.phase(t, testkit.TopicPerfNoCleanup, func(t *testing.T) {
		d.AssertShape(t, r.h, false)
		r.searches(t, testkit.TopicPerfNoCleanup)
		for _, op := range []testkit.TopicOp{testkit.TopicOpGet, testkit.TopicOpList} {
			r.readRow(t, testkit.TopicPerfNoCleanup, op, "", "")
		}
		for _, scope := range testkit.TopicPerfScopes {
			r.readRow(t, testkit.TopicPerfNoCleanup, testkit.TopicOpSearch, core.TopicSearchModeLexical, scope)
		}
		r.status(t)
		d.AssertShape(t, r.h, false)
	})
	r.phase(t, testkit.TopicPerfHeldCleanup, func(t *testing.T) {
		if _, err := os.Stat(d.CleanupGate); !os.IsNotExist(err) {
			t.Fatalf("cleanup gate must start absent: %v", err)
		}
		for i := range d.Plan.Owners {
			r.call(t, i, d.WriteRequest(i, testkit.TopicOpDelete), testkit.TopicPerfHeldCleanup, false)
		}
		r.closeSessions(t)
		for i := range d.Plan.Owners {
			d.RestoreDeleted(t, r.h, i, testkit.TopicPerfFirstTopic)
		}
		r.restart(t)
		d.WaitSettled(t, true)
		// Positive obsolete-vector counts coexist with exactly the full live
		// workload. Deleting alone would make the timing premise too small.
		d.AssertShape(t, r.h, true)
		r.searches(t, testkit.TopicPerfHeldCleanup)
		d.AssertShape(t, r.h, true)
		testkit.ReleaseTopicCleanupHold(t, d.CleanupGate)
		d.WaitSettled(t, false)
		d.AssertShape(t, r.h, false)
	})
	r.phase(t, testkit.TopicPerfAfterChurn, func(t *testing.T) {
		r.closeSessions(t)
		for round := 0; round < testkit.TopicPerfChurnRounds; round++ {
			d.Reseed(t, r.h)
		}
		r.restart(t)
		d.WaitSettled(t, false)
		d.AssertShape(t, r.h, false)
		r.searches(t, testkit.TopicPerfAfterChurn)
		for _, partition := range testkit.TopicVectorPartitions(t, d.StateDir, "") {
			t.Logf("Topic perf after-churn partition: %+v (chunk bound checked by TestTopicsWriteLock_HoldSpacingAndAvailability)", partition)
		}
	})
	r.phase(t, testkit.TopicPerfWrites, func(t *testing.T) {
		// Every search interval is complete before any key-changing or
		// destructive sample can create embedding/background work.
		for _, pair := range [][]testkit.TopicOp{
			{testkit.TopicOpRemove, testkit.TopicOpAdd},
			{testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove},
		} {
			values := map[testkit.TopicOp][]time.Duration{}
			for i := 0; i < testkit.TopicPerfMinSamples; i++ {
				owner := i % len(d.Plan.Owners)
				for _, op := range pair {
					sample := r.call(t, owner, d.WriteRequest(owner, op), testkit.TopicPerfWrites, true)
					values[op] = append(values[op], sample.Timing.Duration)
				}
			}
			for _, op := range pair {
				topicPerfReport(t, string(op), testkit.TopicPerfWrites, values[op], testkit.TopicPerfOperationP95, testkit.TopicPerfMinSamples)
			}
		}
		d.WaitSettled(t, false)
		d.AssertShape(t, r.h, false)
		for _, op := range []testkit.TopicOp{testkit.TopicOpDelete, testkit.TopicOpMerge} {
			var values []time.Duration
			for i := 0; i < testkit.TopicPerfDestructiveSamples; i++ {
				owner := i % len(d.Plan.Owners)
				indices := []int{testkit.TopicPerfFirstTopic}
				if op == testkit.TopicOpMerge {
					indices = append(indices, testkit.TopicPerfSecondTopic)
				}
				d.AssertTopics(t, owner, indices...)
				sample := r.call(t, owner, d.WriteRequest(owner, op), testkit.TopicPerfWrites, true)
				values = append(values, sample.Timing.Duration)
				r.closeSessions(t)
				if op == testkit.TopicOpDelete {
					d.RestoreDeleted(t, r.h, owner, testkit.TopicPerfFirstTopic)
				} else {
					d.RestoreMerged(t, r.h, owner)
				}
				r.restart(t)
				d.WaitSettled(t, false)
				d.AssertTopics(t, owner, indices...)
			}
			topicPerfReport(t, string(op), testkit.TopicPerfWrites, values, testkit.TopicPerfTarget(d.WriteRequest(testkit.TopicPerfFirstTopic, op)), testkit.TopicPerfDestructiveSamples)
		}
		d.AssertShape(t, r.h, false)
	})
	r.phase(t, "transaction-holds", func(t *testing.T) { r.finish(t) })
}

func (r *topicPerfRun) phase(t *testing.T, name string, work func(*testing.T)) {
	t.Helper()
	if !t.Run(name, func(t *testing.T) {
		start := time.Now()
		defer func() { t.Logf("Topic perf phase=%s wall=%s", name, time.Since(start)) }()
		work(t)
	}) {
		t.FailNow()
	}
}

func (r *topicPerfRun) rememberLog(t *testing.T) {
	t.Helper()
	path := testkit.TopicTxLogPath(r.h.Env)
	if path == "" {
		t.Fatal("Topic perf measured serve has no transaction record")
	}
	if !slices.Contains(r.paths, path) {
		r.paths = append(r.paths, path)
	}
}

func (r *topicPerfRun) restart(t *testing.T) {
	t.Helper()
	r.closeSessions(t)
	h, err := testkit.RestartTopicReleaseServe(r.root, r.h, r.opts)
	if err != nil {
		t.Fatal(err)
	}
	if h.StateDir != r.d.StateDir {
		t.Fatal("Topic perf restart changed state directory")
	}
	r.h = h
	r.d.Track(h)
	r.rememberLog(t)
	r.d.AssertNormalStart(t, h)
	for _, owner := range r.d.Plan.Owners {
		ctx, cancel := context.WithTimeout(r.d.Context, testkit.TopicPerfCallTimeout)
		session, err := testkit.DialMCPHTTPCaller(ctx, h.MCPURL, testkit.CallerLiteral(owner.Owner))
		cancel()
		if err != nil {
			t.Fatal(err)
		}
		r.owners = append(r.owners, session)
	}
	ctx, cancel := context.WithTimeout(r.d.Context, testkit.TopicPerfCallTimeout)
	defer cancel()
	r.adminSession, err = testkit.DialMCPHTTPCaller(ctx, h.MCPURL, r.admin)
	if err != nil {
		t.Fatal(err)
	}
}

func (r *topicPerfRun) closeSessions(t *testing.T) {
	t.Helper()
	for _, session := range r.owners {
		if err := session.Close(); err != nil {
			t.Errorf("Topic perf close owner session: %v", err)
		}
	}
	r.owners = nil
	if r.adminSession != nil {
		if err := r.adminSession.Close(); err != nil {
			t.Errorf("Topic perf close admin session: %v", err)
		}
		r.adminSession = nil
	}
}

func (r *topicPerfRun) call(t *testing.T, owner int, req testkit.TopicRequest, condition string, measured bool) testkit.TopicPerfSample {
	t.Helper()
	readSnapshot := func() (testkit.TopicPerfWriteSnapshot, error) {
		ctx, cancel := context.WithTimeout(r.d.Context, testkit.TopicPerfCallTimeout)
		defer cancel()
		return testkit.ReadTopicPerfWriteSnapshot(ctx, r.d.StateDir, r.d.Plan.Owners[owner].Owner, req)
	}
	write := req.Op == testkit.TopicOpAdd || req.Op == testkit.TopicOpRemove || req.Op == testkit.TopicOpDelete || req.Op == testkit.TopicOpAliasAdd || req.Op == testkit.TopicOpAliasRemove || req.Op == testkit.TopicOpMerge
	var before testkit.TopicPerfWriteSnapshot
	if write {
		var err error
		before, err = readSnapshot()
		if err != nil {
			t.Fatal(err)
		}
	}
	result, timing, err := r.owners[owner].CallTopicTimed(r.d.Context, req)
	if err == nil && write {
		after, e := readSnapshot()
		if e != nil {
			t.Fatal(e)
		}
		err = testkit.CheckTopicPerfMutation(req, before, after)
	}

	if err == nil {
		if req.Op == testkit.TopicOpGet || req.Op == testkit.TopicOpList || req.Op == testkit.TopicOpSearch {
			err = r.d.CheckReadResult(owner, req, result)
		} else {
			err = testkit.CheckTopicPerfResult(req, result)
		}
	}
	if err != nil {
		t.Fatalf("operation=%s condition=%s target=%s completed-samples=%d: %v", req.Op, condition, testkit.TopicPerfTarget(req), len(r.samples), err)
	}
	sample := testkit.TopicPerfSample{Operation: req.Op, Condition: condition, Timing: timing}
	if req.Op == testkit.TopicOpSearch {
		sample.Mode = *req.Mode
		sample.Scope = testkit.TopicPerfAcross
		if req.Key != nil {
			sample.Scope = testkit.TopicPerfWithin
		}
	}
	if measured {
		r.samples = append(r.samples, sample)
	}
	return sample
}

func (r *topicPerfRun) readRow(t *testing.T, condition string, op testkit.TopicOp, mode, scope string) {
	t.Helper()
	readCount := func() (int, error) {
		ctx, cancel := context.WithTimeout(r.d.Context, testkit.TopicPerfCallTimeout)
		defer cancel()
		return testkit.CountTopicQueryLogStateDir(ctx, r.d.StateDir)
	}
	before, err := readCount()
	if err != nil {
		t.Fatal(err)
	}
	var durations []time.Duration
	for i := 0; i < testkit.TopicPerfMinSamples; i++ {
		owner := i % len(r.d.Plan.Owners)
		req := r.d.ReadRequest(owner, op, mode, scope)
		sample := r.call(t, owner, req, condition, true)
		durations = append(durations, sample.Timing.Duration)
	}
	after, err := readCount()
	if err != nil || after-before != len(durations) {
		t.Fatalf("operation=%s condition=%s query log rows=%d calls=%d: %v", op, condition, after-before, len(durations), err)
	}
	label := fmt.Sprintf("%s/%s/%s", op, mode, scope)
	topicPerfReport(t, label, condition, durations, testkit.TopicPerfTarget(r.d.ReadRequest(testkit.TopicPerfFirstTopic, op, mode, scope)), testkit.TopicPerfMinSamples)
}

func (r *topicPerfRun) searches(t *testing.T, condition string) {
	t.Helper()
	for _, mode := range testkit.TopicPerfSearchModes {
		for _, scope := range testkit.TopicPerfScopes {
			r.readRow(t, condition, testkit.TopicOpSearch, mode, scope)
		}
	}
}

func (r *topicPerfRun) status(t *testing.T) {
	t.Helper()
	sessions := append(slices.Clone(r.owners), r.adminSession)
	for audience, session := range sessions {
		admin := audience == len(r.owners)
		var durations []time.Duration
		for i := 0; i < testkit.TopicPerfStatusSamples; i++ {
			ctx, cancel := context.WithTimeout(r.d.Context, testkit.TopicPerfCallTimeout)
			status, elapsed, err := testkit.TopicPerfStatus(ctx, session, admin)
			cancel()
			if err != nil {
				t.Fatalf("operation=status audience=%d condition=%s samples=%d topics probe deadline: %v", audience, testkit.TopicPerfNoCleanup, len(durations), err)
			}
			if status.Topics == nil {
				t.Fatal("status omitted topics within probe deadline")
			}
			if admin {
				if status.Topics.Admin == nil || status.Topics.Admin.Pending != 0 || status.Topics.Admin.Failed != 0 || status.Topics.Admin.AwaitingReembed != 0 {
					t.Fatalf("status admin workload: %+v", status.Topics)
				}
			} else if owner := status.Topics.Owner; owner == nil || owner.TopicsUsed != testkit.TopicPerfTopicsPerOwner || owner.ValuesUsed != testkit.TopicPerfValuesPerOwner || owner.NotYetSearchable != 0 || owner.AwaitingReembed != 0 {
				t.Fatalf("status owner workload: %+v", status.Topics)
			}
			durations = append(durations, elapsed)
		}
		t.Logf("operation=status audience=%d admin=%t condition=%s %s target=topics-present verdict=pass whole-call-log-only holds=none", audience, admin, testkit.TopicPerfNoCleanup, perfSummary(durations))
	}
}

func topicPerfReport(t *testing.T, operation, condition string, values []time.Duration, target time.Duration, minimum int) {
	t.Helper()
	if len(values) < minimum {
		t.Fatalf("operation=%s condition=%s target=%s samples=%d minimum=%d", operation, condition, target, len(values), minimum)
	}
	p95 := percentile(values, testkit.TopicPerfPercentile)
	verdict := "pass"
	if p95 > target {
		verdict = "FAIL"
	}
	t.Logf("operation=%s condition=%s %s target=%s verdict=%s", operation, condition, perfSummary(values), target, verdict)
	if p95 > target {
		t.Fatalf("operation=%s condition=%s p95=%s target=%s samples=%d; preserve evidence and escalate without tuning", operation, condition, p95, target, len(values))
	}
}

func (r *topicPerfRun) finish(t *testing.T) {
	t.Helper()
	if r.finished || r.h == nil {
		return
	}
	r.finished = true
	r.closeSessions(t)
	if err := r.d.Stop(); err != nil {
		t.Errorf("Topic perf stop before final records: %v", err)
	}
	records := r.d.CheckRecords(t, r.paths)
	holds := map[testkit.TopicOp][]time.Duration{}
	reads := map[string]bool{}
	for _, sample := range r.samples {
		attributed := testkit.TopicPerfCallHolds(records, sample)
		isRead := sample.Operation == testkit.TopicOpGet || sample.Operation == testkit.TopicOpList || sample.Operation == testkit.TopicOpSearch
		if isRead {
			if len(attributed) != 0 {
				t.Fatalf("operation=%s condition=%s unexpectedly recorded %d Topic transactions", sample.Operation, sample.Condition, len(attributed))
			}
			reads[fmt.Sprintf("%s/%s/%s condition=%s", sample.Operation, sample.Mode, sample.Scope, sample.Condition)] = true
		} else {
			if len(attributed) == 0 {
				t.Fatalf("operation=%s condition=%s target=%s samples=1 has no attributed foreground transaction", sample.Operation, sample.Condition, testkit.TopicPerfHoldP95)
			}
			holds[sample.Operation] = append(holds[sample.Operation], attributed...)
		}
	}
	labels := make([]string, 0, len(reads))
	for label := range reads {
		labels = append(labels, label)
	}
	slices.Sort(labels)
	for _, label := range labels {
		t.Logf("operation=%s hold=none (no Topic transaction)", label)
	}
	for _, op := range []testkit.TopicOp{testkit.TopicOpAdd, testkit.TopicOpRemove, testkit.TopicOpAliasAdd, testkit.TopicOpAliasRemove, testkit.TopicOpDelete, testkit.TopicOpMerge} {
		if len(holds[op]) == 0 {
			continue
		} // an earlier phase failure has its own diagnostic
		minimum := testkit.TopicPerfMinSamples
		if op == testkit.TopicOpDelete || op == testkit.TopicOpMerge {
			minimum = testkit.TopicPerfDestructiveSamples
		}
		topicPerfReport(t, string(op)+"/write-lock-hold", testkit.TopicPerfWrites, holds[op], testkit.TopicPerfHoldP95, minimum)
	}
}
