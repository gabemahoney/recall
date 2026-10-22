package worker_test

// Opt-in, sidecar-free reproduction of the Topic backlog at the release gate's owner/value
// scale. It measures real worker rounds, vec0 replacement and recorded clocks;
// fixture seeding is excluded from the measured windows. Default unit runs skip
// it. RECALL_TOPIC_BACKLOG_MEASURE=windows measures three seeded progress windows;
// =drain processes every value. The model filter can select one lexical direction.

import (
	"context"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

const topicBacklogMeasuredLatency = 660 * time.Millisecond
const topicBacklogWindowBatches = 8
const topicBacklogMeasureOwners = 7
const topicBacklogMeasureValueBytes = 1024

func TestTopicEmbedBacklogFullShapeMeasurement(t *testing.T) {
	mode := os.Getenv("RECALL_TOPIC_BACKLOG_MEASURE")
	if mode == "" {
		t.Skip("opt-in full-size fake measurement; set RECALL_TOPIC_BACKLOG_MEASURE=windows or drain")
	}
	if mode != "windows" && mode != "drain" {
		t.Fatal("unknown measurement mode")
	}
	filter := os.Getenv("RECALL_TOPIC_BACKLOG_MODEL")
	if filter != "" && filter != testkit.UpgradeFakeModelIDAlpha && filter != testkit.UpgradeFakeModelIDGamma {
		t.Fatalf("unknown RECALL_TOPIC_BACKLOG_MODEL %q", filter)
	}
	testkit.SetClosedSidecarEnv(t)
	for _, current := range []string{testkit.UpgradeFakeModelIDAlpha, testkit.UpgradeFakeModelIDGamma} {
		if filter != "" && filter != current {
			continue
		}
		t.Run(current, func(t *testing.T) {
			topicBacklogMeasure(t, mode, current)
		})
	}
}

func topicBacklogMeasure(t *testing.T, mode, current string) {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	rec := testkit.RecordTopicTx(t, s)
	old := testkit.UpgradeFakeModelIDBeta
	if err := s.RecordTopicModelAtNormalStart(ctx, old); err != nil {
		t.Fatal(err)
	}
	owners := testkit.TopicOwnerIdentities(topicBacklogMeasureOwners)
	perOwner := config.DefaultTopicsMaxValues
	total := len(owners) * perOwner
	seeds := make([]store.TopicSeedResult, len(owners))
	values := testkit.TopicStoreValues(perOwner, topicBacklogMeasureValueBytes)
	seedStarted := time.Now()
	for i, owner := range owners {
		input := store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{testkit.TopicStoreKeys[0]}}
		for _, value := range values {
			input.Values = append(input.Values, store.TopicSeedValue{Bytes: value})
		}
		seeds[i], err = s.TestOnlySeedTopicValues(ctx, input)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.TestOnlySeedTopicVectors(ctx, store.TopicVectorSeed{Owner: owner, Model: old, ValueNumbers: seeds[i].ValueNumbers, Vector: func(n int64) []float32 { return testkit.TopicStoreVector(int(n)) }}); err != nil {
			t.Fatal(err)
		}
		t.Logf("fixture owner=%d/%d values=%d actual_old_vectors=%d elapsed=%s", i+1, len(owners), (i+1)*perOwner, (i+1)*perOwner, time.Since(seedStarted))
	}
	if err := s.RecordTopicModelAtUpgradeStart(ctx, current); err != nil {
		t.Fatal(err)
	}
	if changed, err := s.StartTopicReembedPhase(ctx, current); err != nil || !changed {
		t.Fatalf("start phase=%t: %v", changed, err)
	}
	concepts, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatal(err)
	}
	emb, err := testkit.NewUpgradeFakeEmbedder(current, concepts, testkit.UpgradeFakeSlowEmbed(topicBacklogMeasuredLatency))
	if err != nil {
		t.Fatal(err)
	}
	gate := embedgate.New(embedgate.Options{RecordLimit: total/worker.TopicEmbedMaxInputs + topicBacklogWindowBatches*4})
	wk, err := worker.NewTopicEmbed(worker.TopicEmbedOptions{Store: s, Embedder: emb, Gate: gate})
	if err != nil {
		t.Fatal(err)
	}
	counts := testkit.TopicEmbeddingCounts(t, dir)
	if counts.ReembedPhase == nil || counts.ReembedPhase.Awaiting != int64(total) {
		t.Fatalf("full fixture counts=%+v want backlog=%d", counts, total)
	}
	if oldCount, currentCount := testkit.TopicVectorCount(t, dir, old), testkit.TopicVectorCount(t, dir, current); oldCount != int64(total) || currentCount != 0 {
		t.Fatalf("full fixture actual vectors: old=%d current=%d want %d/0", oldCount, currentCount, total)
	}
	completed := 0
	measuredInputs := 0
	var measuredElapsed time.Duration
	var roundsElapsed time.Duration
	processedInputs := 0
	round := func() int {
		started := time.Now()
		stats, err := wk.Round(ctx)
		roundsElapsed += time.Since(started)
		if err != nil || stats.Applied != stats.Inputs || stats.Discarded != 0 || stats.Unavailable || stats.Inputs == 0 || stats.Inputs > worker.TopicEmbedMaxInputs {
			t.Fatalf("completed=%d round=%+v: %v", completed, stats, err)
		}
		completed += stats.Applied
		processedInputs += stats.Inputs
		if completed > total {
			t.Fatalf("processed beyond fixture: %d > %d", completed, total)
		}
		return stats.Inputs
	}
	drainStarted := time.Now()
	for stage, target := range []int{0, total / 2, total - topicBacklogWindowBatches*worker.TopicEmbedMaxInputs} {
		if mode == "windows" {
			// Seed a later progress snapshot with actual current-model vectors,
			// preserving all 175,000 value/FTS rows and actual old-model vectors.
			// Existing worker-completed current vectors are never inserted twice.
			for i, owner := range owners {
				lo := max(completed-i*perOwner, 0)
				hi := min(max(target-i*perOwner, 0), perOwner)
				if lo >= hi {
					continue
				}
				if _, err := s.TestOnlySeedTopicVectors(ctx, store.TopicVectorSeed{Owner: owner, Model: current, ValueNumbers: seeds[i].ValueNumbers[lo:hi], Vector: func(n int64) []float32 { return testkit.TopicStoreVector(int(n)) }}); err != nil {
					t.Fatal(err)
				}
			}
			completed = target
		} else {
			// Drain the intervening values without extending the sampled window.
			// Every sample below contains eight calls, including the late tail.
			for completed < target {
				round()
			}
		}
		previousRecords := len(rec.Records())
		previousBatches := len(testkit.ReadGateRecord(t, gate).Batches)
		windowStart := completed
		started := time.Now()
		windowInputs := 0
		for batch := 0; batch < topicBacklogWindowBatches; batch++ {
			if completed == total {
				t.Fatalf("window %d ended before eight batches", stage)
			}
			windowInputs += round()
		}
		elapsed := time.Since(started)
		measuredInputs += windowInputs
		measuredElapsed += elapsed
		records := rec.Records()
		window := records[previousRecords:]
		raw := int64(0)
		selection := time.Duration(0)
		maxHold := time.Duration(0)
		for _, record := range window {
			if record.Kind == store.TopicTxWorkerSelection {
				raw += record.ValueRowsRead
				selection += record.Ended.Sub(record.Began)
			}
			if record.Kind != store.TopicTxSeeding {
				maxHold = max(maxHold, record.LockHold)
			}
		}
		if err := testkit.CheckTopicTxAll(window); err != nil {
			t.Fatal(err)
		}
		gateRecord := testkit.ReadGateRecord(t, gate)
		batches := gateRecord.Batches[previousBatches:]
		if len(batches) != topicBacklogWindowBatches {
			t.Fatalf("window %d gate calls=%d want %d", stage, len(batches), topicBacklogWindowBatches)
		}
		gateTime, gateWait := time.Duration(0), time.Duration(0)
		for _, batch := range batches {
			if batch.Kind != embedgate.KindBacklog || batch.Completed.IsZero() {
				t.Fatalf("unexpected gate batch %+v", batch)
			}
			gateTime += batch.Completed.Sub(batch.Admitted)
			gateWait += batch.Admitted.Sub(batch.Reached)
		}
		counts := testkit.TopicEmbeddingCounts(t, dir)
		if counts.ReembedPhase == nil || counts.ReembedPhase.Awaiting != int64(total-completed) || counts.Failed != 0 || counts.Pending != 0 {
			t.Fatalf("completed=%d durable counts %+v", completed, counts)
		}
		t.Logf("MEASURE mode=%s model=%s stage=%s window_start=%d completed=%d remaining=%d window_inputs=%d calls=%d elapsed=%s values_per_second=%.3f selection=%s raw_rows=%d gate_admitted=%s gate_wait=%s max_write_lock=%s projected_175k=%s", mode, current, []string{"early", "middle", "late"}[stage], windowStart, completed, total-completed, windowInputs, len(batches), elapsed, float64(windowInputs)/elapsed.Seconds(), selection, raw, gateTime, gateWait, maxHold, time.Duration(float64(total)*float64(elapsed)/float64(windowInputs)))
	}
	if mode == "drain" {
		for completed < total {
			round()
		}
		if ended, err := wk.Check(ctx); err != nil || !ended {
			t.Fatalf("full drain did not end phase=%t: %v", ended, err)
		}
		drainElapsed := time.Since(drainStarted)
		counts := testkit.TopicEmbeddingCounts(t, dir)
		if processedInputs != total || counts.ReembedPhase != nil || counts.Pending != 0 || counts.Failed != 0 {
			t.Fatalf("full drain inputs=%d want %d durable counts=%+v", processedInputs, total, counts)
		}
		// This worker replaces current-model keys; the separate deletion pass
		// owns removal of vectors retained for the old model.
		oldCount, currentCount, missing := testkit.TopicVectorCount(t, dir, old), testkit.TopicVectorCount(t, dir, current), testkit.TopicMissingVectorCount(t, dir)
		if oldCount != int64(total) || currentCount != int64(total) || missing != 0 {
			t.Fatalf("full drain actual vectors: old=%d current=%d missing=%d want %d/%d/0", oldCount, currentCount, missing, total, total)
		}
		t.Logf("FULL_DRAIN_VECTORS old=%d current=%d missing=%d phase_ended=true pending=%d failed=%d", oldCount, currentCount, missing, counts.Pending, counts.Failed)
		t.Logf("FULL_DRAIN values=%d elapsed=%s rounds_elapsed=%s values_per_second=%.3f inference_floor=%s target_30min_met=%t", completed, drainElapsed, roundsElapsed, float64(processedInputs)/drainElapsed.Seconds(), time.Duration((total+worker.TopicEmbedMaxInputs-1)/worker.TopicEmbedMaxInputs)*topicBacklogMeasuredLatency, drainElapsed <= 30*time.Minute)
	}
	all := rec.Records()
	all = slices.DeleteFunc(all, func(r store.TopicTxStats) bool { return r.Kind == store.TopicTxSeeding })
	if err := testkit.CheckTopicTxAll(all); err != nil {
		t.Fatal(err)
	}
	var raw int64
	var selection, maxHold time.Duration
	for _, record := range all {
		if record.Kind == store.TopicTxWorkerSelection {
			raw += record.ValueRowsRead
			selection += record.Ended.Sub(record.Began)
		}
		maxHold = max(maxHold, record.LockHold)
	}
	gateRecord := testkit.ReadGateRecord(t, gate)
	testkit.CheckGate(t, gateRecord, testkit.GateTopicChecks...)
	testkit.CheckGate(t, gateRecord, testkit.GateTopicInputViolations)
	t.Logf("MEASURE_END mode=%s model=%s measured_inputs=%d measured_elapsed=%s fixture_values=%d seeded_progress=%t all_calls=%d all_selection=%s all_raw_rows=%d all_max_write_lock=%s", mode, current, measuredInputs, measuredElapsed, total, mode == "windows", len(gateRecord.Batches), selection, raw, maxHold)
}
