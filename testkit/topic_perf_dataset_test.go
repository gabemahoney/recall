//go:build release

package testkit

// Fixture-budget, message-load lifecycle and workload-proof checks: no recall
// process or real backend is started. The timeout check evaluates make without
// running a release recipe.
import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
)

// Override only the outer deadline. Fixture construction does not start a
// process, seed the full population, or dial either required endpoint.
type topicPerfDeadlineTB struct {
	*testing.T
	at time.Time
	ok bool
}

func (tb topicPerfDeadlineTB) Deadline() (time.Time, bool) { return tb.at, tb.ok }

func TestTopicLockDataset_OwnBudgetNearSuiteDeadline(t *testing.T) {
	for _, tc := range []struct {
		name string
		left time.Duration
		ok   bool
	}{
		{"inside suite cleanup margin", time.Minute, true},
		{"ample suite time", 6 * time.Hour, true},
		{"no suite deadline", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			SetClosedSidecarEnv(t)
			tb := topicPerfDeadlineTB{T: t, at: time.Now().Add(tc.left), ok: tc.ok}
			started := time.Now()
			d := NewTopicLockDataset(tb)
			created := time.Now()
			deadline, ok := d.Context.Deadline()
			if !ok || deadline.Before(started.Add(TopicLockFixtureTimeout)) || deadline.After(created.Add(TopicLockFixtureTimeout)) {
				t.Fatalf("fixture deadline=%v (set=%t), want its own %s from construction [%v, %v]", deadline, ok, TopicLockFixtureTimeout, started, created)
			}
			if err := d.Context.Err(); err != nil {
				t.Fatalf("fixture inherited exhausted suite remainder: %v", err)
			}
			d.cancel()
			if err := d.Context.Err(); err != context.Canceled {
				t.Fatalf("fixture cancellation=%v", err)
			}
		})
	}
}

func TestTopicPerfDataset_RetainsSuiteDeadlineMargin(t *testing.T) {
	SetClosedSidecarEnv(t)
	at := time.Now().Add(time.Hour)
	d := NewTopicPerfDataset(topicPerfDeadlineTB{T: t, at: at, ok: true})
	if deadline, ok := d.Context.Deadline(); !ok || !deadline.Equal(at.Add(-visibilityPerfDeadlineMargin)) {
		t.Fatalf("SR-16.1 deadline=%v (set=%t), want suite deadline minus %s", deadline, ok, visibilityPerfDeadlineMargin)
	}
}

// All three full deletion passes, the stale pass's live-row reads, and
// terminal state batches must fit alongside measured churn/merge/other work.
// Keep the calculation independent of the implementation's private counters.
func TestTopicLockDataset_FullWorkloadBudget(t *testing.T) {
	deletionBatches := (TopicPerfTotalValues + 31) / 32
	liveReadBatches := (TopicPerfTotalValues + 63) / 64
	batches := 3*deletionBatches + liveReadBatches + 4
	if TopicPerfTotalValues != 175000 || batches != 19146 {
		t.Fatalf("full workload population=%d batches=%d", TopicPerfTotalValues, batches)
	}
	passBudget := time.Duration(batches) * (store.TopicBatchSpacing + store.TopicHoldLimit)
	measuredPhases := 4*12*time.Minute + 2*13*time.Minute + 45*time.Minute
	want := 3 * (passBudget + measuredPhases) / 2
	if TopicLockFixtureTimeout != want {
		t.Fatalf("fixture timeout=%s, want %s for %d full pass batches (%s), measured phases (%s), and 1.5x margin", TopicLockFixtureTimeout, want, batches, passBudget, measuredPhases)
	}
	t.Logf("full pass batches=%d pass=%s other phases=%s fixture=%s", batches, passBudget, measuredPhases, TopicLockFixtureTimeout)
}

// Evaluate make's effective default without running a release recipe. Gate #5
// spent 2h35m50.974s outside this fixture; reserve that work with a 1.5x margin
// in addition to the fixture's independently margined complete workload.
func TestTopicLockDataset_ReleaseTimeoutReservesSuiteMargins(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), ProbeBackstopTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "make", "--no-print-directory", "-f", filepath.Join(moduleRoot(t), "Makefile"), "-f", "-", "afv-print-timeout")
	cmd.Stdin = strings.NewReader(".PHONY: afv-print-timeout\nafv-print-timeout:\n\t@echo $(RELEASE_TEST_TIMEOUT)\n")
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if key != "MAKEFLAGS" && key != "MFLAGS" && key != "GNUMAKEFLAGS" && key != "RELEASE_TEST_TIMEOUT" {
			cmd.Env = append(cmd.Env, entry)
		}
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("read make release timeout: %v: %s", err, out)
	}
	budget, err := time.ParseDuration(strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatalf("release timeout %q: %v", out, err)
	}
	const gate5Rest = 2*time.Hour + 35*time.Minute + 50974*time.Millisecond
	reserved := TopicLockFixtureTimeout + 3*gate5Rest/2
	if budget != 12*time.Hour || budget < reserved {
		t.Fatalf("release timeout=%s, require 12h default covering fixture=%s plus 1.5x remaining gate work=%s (total=%s)", budget, TopicLockFixtureTimeout, 3*gate5Rest/2, reserved)
	}
	t.Logf("release=%s fixture+remaining=%s spare=%s", budget, reserved, budget-reserved)
}

func TestTopicPerfMutationProofRejectsSatisfiedRequests(t *testing.T) {
	plan := PlanTopicPerf(TopicPerfSeed)
	topics := plan.Owners[0].Topics
	page := func(topic TopicPerfTopic) store.TopicGetPage {
		p := store.TopicGetPage{Found: true, DisplayKey: topic.Key, Aliases: slices.Clone(topic.Aliases)}
		for i, v := range topic.Values() {
			p.Values = append(p.Values, store.TopicGetValue{Position: int64(i), Bytes: []byte(v)})
		}
		return p
	}
	snapshot := func(pages ...store.TopicGetPage) TopicPerfWriteSnapshot {
		out := TopicPerfWriteSnapshot{Pages: pages}
		seen := map[string]bool{}
		for _, p := range pages {
			if !p.Found || seen[p.DisplayKey] {
				continue
			}
			seen[p.DisplayKey] = true
			out.Usage.TopicsUsed++
			out.Usage.ValuesUsed += int64(len(p.Values))
			out.Usage.BytesUsed += int64(len(p.DisplayKey))
			for _, k := range p.Aliases {
				out.Usage.BytesUsed += int64(len(k))
			}
			for _, v := range p.Values {
				out.Usage.BytesUsed += int64(len(v.Bytes))
			}
		}
		return out
	}
	for _, op := range []TopicOp{TopicOpAdd, TopicOpRemove, TopicOpAliasAdd, TopicOpAliasRemove, TopicOpDelete, TopicOpMerge} {
		t.Run(string(op), func(t *testing.T) {
			p := page(topics[0])
			request := TopicRequest{Op: op, Key: TopicKeyArg(p.DisplayKey)}
			before, after := snapshot(p), snapshot(p)
			switch op {
			case TopicOpAdd, TopicOpRemove:
				request.Values = []string{string(p.Values[len(p.Values)-1].Bytes)}
				smaller := p
				smaller.Values = slices.Clone(p.Values[:len(p.Values)-1])
				before = snapshot(smaller)
				if op == TopicOpRemove {
					before, after = after, before
				}
			case TopicOpAliasAdd, TopicOpAliasRemove:
				request.Aliases = []string{TopicPerfExtraAlias}
				larger := p
				larger.Aliases = append(slices.Clone(p.Aliases), TopicPerfExtraAlias)
				after = snapshot(larger)
				if op == TopicOpAliasRemove {
					before, after = after, before
				}
			case TopicOpDelete:
				after = snapshot(store.TopicGetPage{})
			case TopicOpMerge:
				source := page(topics[1])
				request = TopicMergeReq(p.DisplayKey, source.DisplayKey)
				before = snapshot(p, source)
				merged := p
				merged.Aliases = slices.Concat(p.Aliases, []string{source.DisplayKey}, source.Aliases)
				merged.Values = slices.Concat(p.Values, source.Values)
				after = snapshot(merged, merged)
			}
			if err := CheckTopicPerfMutation(request, before, after); err != nil {
				t.Fatalf("real mutation rejected: %v", err)
			}
			if err := CheckTopicPerfMutation(request, before, before); err == nil {
				t.Fatal("no-op from unchanged premise passed")
			}
			if err := CheckTopicPerfMutation(request, after, after); err == nil {
				t.Fatal("already-satisfied repeat became a mutation sample")
			}
		})
	}
}

// The write-lock plan uses full bounded batches; the latency plan uses one
// item. Their shared result check must preserve both populations.
func TestTopicPerfResultChecksFullSuppliedBatch(t *testing.T) {
	values := TopicItemStrings(TopicAddCallLimitCases().ItemAt)
	aliases := TopicAliasCallLimitCases().ItemAt
	for _, op := range []TopicOp{TopicOpAdd, TopicOpRemove, TopicOpAliasAdd, TopicOpAliasRemove} {
		t.Run(string(op), func(t *testing.T) {
			req := TopicRequest{Op: op, Key: TopicKeyArg(TopicKeyPlaceholder)}
			res := TopicResult{Op: op}
			switch op {
			case TopicOpAdd:
				req.Values = values
				res.Add = &core.TopicAddResult{Outcomes: TopicStoredOutcomes(len(values))}
			case TopicOpRemove:
				req.Values = values
				res.Remove = &core.TopicRemoveResult{Outcomes: TopicNotStoredOutcomes(len(values))}
			case TopicOpAliasAdd:
				req.Aliases = aliases
				res.AliasAdd = &core.TopicAliasAddResult{Outcomes: TopicSetOutcomes(len(aliases))}
			case TopicOpAliasRemove:
				req.Aliases = aliases
				res.AliasRemove = &core.TopicAliasRemoveResult{Outcomes: TopicNotSetOutcomes(len(aliases))}
			}
			if err := CheckTopicPerfResult(req, res); err != nil {
				t.Fatal(err)
			}
			switch op {
			case TopicOpAdd:
				res.Add.Outcomes = res.Add.Outcomes[:len(values)-1]
			case TopicOpRemove:
				res.Remove.Outcomes = res.Remove.Outcomes[:len(values)-1]
			case TopicOpAliasAdd:
				res.AliasAdd.Outcomes = res.AliasAdd.Outcomes[:len(aliases)-1]
			case TopicOpAliasRemove:
				res.AliasRemove.Outcomes = res.AliasRemove.Outcomes[:len(aliases)-1]
			}
			if err := CheckTopicPerfResult(req, res); err == nil {
				t.Fatal("incomplete supplied batch accepted")
			}
		})
	}
}

// Scoped pages omit display keys; their values still have to belong to the
// requested Topic and owner. All-Topics pages identify each hit by display key.
func TestTopicPerfSearchReadScope(t *testing.T) {
	d := TopicPerfDataset{Plan: PlanTopicPerf(TopicPerfSeed)}
	topic := d.Plan.Owners[0].Topics[TopicPerfFirstTopic]
	otherTopic := d.Plan.Owners[0].Topics[TopicPerfSecondTopic]
	otherOwner := d.Plan.Owners[1].Topics[TopicPerfFirstTopic]
	for _, tc := range []struct {
		name      string
		scope     string
		display   string
		base      int
		duplicate bool
		wantError bool
	}{
		{name: "scoped", scope: TopicPerfWithin, base: topic.ValueBase},
		{name: "scoped unexpected display key", scope: TopicPerfWithin, display: topic.Key, base: topic.ValueBase, wantError: true},
		{name: "scoped other Topic", scope: TopicPerfWithin, base: otherTopic.ValueBase, wantError: true},
		{name: "scoped other owner", scope: TopicPerfWithin, base: otherOwner.ValueBase, wantError: true},
		{name: "scoped duplicate", scope: TopicPerfWithin, base: topic.ValueBase, duplicate: true, wantError: true},
		{name: "all Topics", display: topic.Key, base: topic.ValueBase},
		{name: "all missing display key", base: topic.ValueBase, wantError: true},
		{name: "all other owner", display: otherOwner.Key, base: otherOwner.ValueBase, wantError: true},
		{name: "all wrong Topic value", display: topic.Key, base: otherTopic.ValueBase, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, mode := range []string{core.TopicSearchModeLexical, core.TopicSearchModeSemantic, core.TopicSearchModeHybrid} {
				t.Run(mode, func(t *testing.T) {
					req := d.ReadRequest(0, TopicOpSearch, mode, tc.scope)
					notYet := int64(0)
					res := TopicResult{Op: TopicOpSearch, Search: &core.TopicSearchResult{NotYetSearchable: &notYet}}
					for i := 0; i < core.DefaultK; i++ {
						n := tc.base + i
						if tc.duplicate {
							n = tc.base
						}
						res.Search.Results = append(res.Search.Results, core.TopicSearchRow{DisplayKey: tc.display, Value: TopicReleaseValue(n)})
					}
					if err := d.CheckReadResult(0, req, res); (err != nil) != tc.wantError {
						t.Fatalf("CheckReadResult error=%v, wantError=%t", err, tc.wantError)
					}
				})
			}
		})
	}
}

// Hermetic lifecycle regression: no serve or sidecar is started. Bubble time
// expires the fixture while a query is in flight, then proves stop joins it.
func TestTopicLockMessageLoad_IndependentDeadlineAndJoinedStop(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		fixture, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		started, reply := make(chan context.Context, 1), make(chan struct{})
		closed := false
		result, ready, join := StartTopicLockMessageLoad(fixture, func(ctx context.Context) error {
			started <- ctx
			<-reply
			return ctx.Err()
		}, func() error { closed = true; return nil })
		call := <-started
		<-fixture.Done()
		callErr := call.Err()
		deadline, hasDeadline := call.Deadline()
		wantDeadline := time.Now().Add(TopicPerfCallTimeout - time.Second)
		joined := make(chan struct{})
		go func() { join(); close(joined) }()
		synctest.Wait()
		if closed {
			t.Fatal("session closed before in-flight query completed")
		}
		select {
		case <-joined:
			t.Fatal("stop returned before in-flight query completed")
		default:
		}
		close(reply)
		<-joined
		join() // repeated owner cleanup remains safe
		if callErr != nil {
			t.Fatalf("fixture deadline canceled message query: %v", callErr)
		}
		if !hasDeadline || !deadline.Equal(wantDeadline) {
			t.Fatalf("query lost its own backstop: deadline=%s set=%t", deadline, hasDeadline)
		}
		if err := <-ready; err != nil || result.Queries != 1 || result.Failures != 0 || result.Err != nil || !closed {
			t.Fatalf("joined message load: first=%v queries=%d failures=%d error=%v closed=%t", err, result.Queries, result.Failures, result.Err, closed)
		}
	})
}

func TestTopicLockMessageLoad_RetainsFailures(t *testing.T) {
	t.Parallel()
	queryErr, closeErr := errors.New("message query failed"), errors.New("session close failed")
	for _, tc := range []struct {
		name  string
		query error
		close error
	}{
		{"query error", queryErr, nil},
		{"query timeout", context.DeadlineExceeded, nil},
		{"query and session close errors", queryErr, closeErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				result, ready, join := StartTopicLockMessageLoad(context.Background(), func(ctx context.Context) error {
					if tc.query == context.DeadlineExceeded {
						<-ctx.Done()
						return ctx.Err()
					}
					return tc.query
				}, func() error { return tc.close })
				if err := <-ready; !errors.Is(err, tc.query) {
					t.Fatalf("first query error=%v want=%v", err, tc.query)
				}
				join()
				failures := 1
				if tc.close != nil {
					failures++
				}
				if result.Failures != failures || !errors.Is(result.Err, tc.query) || (tc.close != nil && !errors.Is(result.Err, tc.close)) {
					t.Fatalf("message failures=%d error=%v want %d failures retaining query=%v close=%v", result.Failures, result.Err, failures, tc.query, tc.close)
				}
			})
		})
	}
}
