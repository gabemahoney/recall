package store_test

// Opt-in regression: gate-size lexical/hybrid reads, logged core search,
// and lexical reads during real Topic re-embedding. Only fake inference runs.
// The release fixture helpers are release-tagged, so their deterministic
// text/alias shape is reproduced here. This is a gate predictor, not an RPC
// or real-sidecar release-gate compliance claim.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

// Run serially in the scheduler with identical resources on both bundles:
//
//	RECALL_TOPIC_LEXICAL_PERF=release-shape go test ./internal/store \
//	  -run '^TestTopicLexicalLocalPerf$' -count=1 -v -timeout=30m
//
// release-shape rotates seven owners with 175,000 values and fake vectors.
// Idle store lexical p95 must be <=120ms (headroom below the 200ms gate);
// concurrent store and logged core lexical p95 must be <=200ms. Hybrid keeps
// its 1s target. single-topic is the 25,000-value diagnostic shape, unbounded.
// This test stays serial: it changes environment and measures wall time.
func TestTopicLexicalLocalPerf(t *testing.T) {
	shape := os.Getenv("RECALL_TOPIC_LEXICAL_PERF")
	if shape == "" {
		t.Skip("opt-in Topic lexical timing check: RECALL_TOPIC_LEXICAL_PERF=release-shape or single-topic")
	}
	if shape != "release-shape" && shape != "single-topic" {
		t.Fatalf("unknown Topic lexical timing fixture %q", shape)
	}
	const samples = 100
	const seed = 20261016 // testkit.TopicPerfSeed (release-only)
	const query = "The team reviewed clear observations and prepared a report"
	const valueBytes = 1024 // testkit.TopicReleaseValueBytes (release-only)
	topics := int(testkit.TopicsConfigDefaultMaxTopics)
	values := int(testkit.TopicsConfigDefaultMaxValues)
	if shape == "single-topic" {
		topics = 1
	}
	testkit.SetClosedSidecarEnv(t)
	dir := t.TempDir()
	s, rec := tpOpenIn(t, dir)
	testkit.ConnectorsSingleDisabled(filepath.Join(dir, "source.jsonl")).Write(t, dir)
	testkit.VisibilityEnforced().Write(t, dir)
	deployment, err := core.ResolveTopicDeploymentStateDir(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	owners := []string{tpOwnerA}
	if shape == "release-shape" {
		owners = make([]string, 7) // testkit.TopicReleaseOwnerCount (release-only)
		for i := range owners {
			owners[i] = testkit.JSONLPosterID(fmt.Sprintf("U0EXAMPLE%02d", i+1))
		}
	}
	embedder := testkit.TopicSemanticEmbedder(t)
	probe, err := embedder.Probe(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RecordTopicModelAtNormalStart(t.Context(), probe.ModelID); err != nil {
		t.Fatal(err)
	}
	for ownerIndex, owner := range owners {
		bot, gone := true, false
		if err := s.ApplyPosterReport(t.Context(), owner, fmt.Sprintf("Example research bot %d", ownerIndex+1), &bot, &gone, testkit.ContractEpoch); err != nil {
			t.Fatal(err)
		}
		for topic := range topics {
			key := fmt.Sprintf("Example research notes %02d", topic)
			keys := []store.TopicSeedKey{tlxFold(key)}
			for alias := range 2 {
				keys = append(keys, tlxFold(fmt.Sprintf("Example research reference %03d section %d", topic, alias)))
			}
			seedValues := make([]store.TopicSeedValue, values/topics)
			for i := range seedValues {
				n := seed%1000000 + (ownerIndex*topics+topic)*len(seedValues) + i
				prefix := fmt.Sprintf("Example note number %06d. The team recorded observations, reviewed the evidence and prepared a clear report for the next meeting.", n)
				const sentence = " The team reviewed clear notes."
				text := prefix + strings.Repeat(sentence, (valueBytes-len(prefix))/len(sentence))
				seedValues[i] = store.TopicSeedValue{Bytes: []byte(text)}
			}
			if _, err := s.TestOnlySeedTopicValues(t.Context(), store.TopicSeed{Owner: owner, Keys: keys, Values: seedValues}); err != nil {
				t.Fatal(err)
			}
		}

		if got := testkit.SeedTopicVectors(t, s, owner, embedder, nil); got != values {
			t.Fatalf("owner %d vectors=%d want=%d", ownerIndex, got, values)
		}
		t.Logf("seeded owner=%d topics=%d values/vectors=%d", ownerIndex, topics, values)
	}
	target := tlxFold("Example research notes 00")
	vector, err := embedder.EmbedOne(core.WithNoTruncation(t.Context()), query)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Topic lexical fixture=%s owners=%d topics/owner=%d values/owner=%d total-values/vectors=%d query=%q seed=%d fake-model=%s depth=%d take=%d", shape, len(owners), topics, values, len(owners)*values, query, seed, probe.ModelID, core.DefaultMaxTotal+1, core.DefaultK+1)
	var load *tlxPerfLoad
	for _, tc := range []struct {
		name                                 string
		all, any, hybrid, logged, concurrent bool
	}{
		{name: "idle/within-topic/lexical", all: false},
		{name: "idle/across-topics/lexical", all: true},
		{name: "idle/across-topics/hybrid-any-word-leg", all: true, any: true},
		{name: "idle/within-topic/hybrid-both-legs", any: true, hybrid: true},
		{name: "idle/across-topics/hybrid-both-legs", all: true, any: true, hybrid: true},
		{name: "idle/across-topics/core-logged", all: true, logged: true},
		{name: "concurrent/across-topics/lexical", all: true, concurrent: true},
		{name: "concurrent/across-topics/core-logged", all: true, logged: true, concurrent: true},
	} {
		if tc.concurrent && load == nil {
			load = tlxStartPerfLoad(t, s)
		}
		t.Run(tc.name, func(t *testing.T) {
			read := func(owner string) (store.TopicLexicalPage, error) {
				q := store.TopicLexicalQuery{Owner: owner, FoldedKey: target.Folded, Text: query,
					AllTopics: tc.all, Any: tc.any, Depth: core.DefaultMaxTotal + 1, Take: core.DefaultK + 1}
				if tc.logged {
					result, err := core.TopicSearch(t.Context(), s, core.TopicSearchRequest{
						TopicRequest: core.TopicRequest{Caller: core.DeclareCaller(owner)},
						Text:         query, TextSupplied: true, Mode: core.TopicSearchModeLexical, ModeSupplied: true,
					}, core.WithTopicDeployment(deployment), core.WithTopicQueryLogging(true))
					if err == nil && (len(result.Results) != core.DefaultK || !result.HasMore || result.Cursor == "") {
						t.Fatalf("core result count=%d has_more=%t cursor_present=%t", len(result.Results), result.HasMore, result.Cursor != "")
					}
					page := store.TopicLexicalPage{}
					for _, row := range result.Results {
						page.Hits = append(page.Hits, store.TopicLexicalHit{Bytes: []byte(row.Value), Score: row.Score, DisplayKey: row.DisplayKey})
					}
					return page, err
				}
				if !tc.hybrid {
					return s.ReadTopicLexical(t.Context(), q)
				}
				p, err := s.ReadTopicKNN(t.Context(), store.TopicKNNQuery{TopicLexicalQuery: q, Vector: vector, Hybrid: true})
				if err == nil && (p.NotYetSearchable != 0 || len(p.LexicalHits) != int(q.Depth)) {
					t.Fatalf("hybrid missing-vector count=%d lexical hits=%d want depth=%d", p.NotYetSearchable, len(p.LexicalHits), q.Depth)
				}
				return p.TopicLexicalPage, err
			}
			wants := make([]store.TopicLexicalPage, len(owners))
			for i, owner := range owners {
				wants[i], err = read(owner)
				if err != nil {
					t.Fatal(err)
				}
				count := core.DefaultK + 1
				if tc.hybrid {
					count = core.DefaultMaxTotal + 1
				}
				if tc.logged {
					count = core.DefaultK
				}
				if len(wants[i].Hits) != count {
					t.Fatalf("owner %d warm-up hits=%d want=%d", i, len(wants[i].Hits), count)
				}
				if tc.logged {
					// Independently compare the core page to store ranking. Query
					// logging may write, but cannot change values or score bits.
					page, err := s.ReadTopicLexical(t.Context(), store.TopicLexicalQuery{Owner: owner, Text: query, AllTopics: true, Depth: core.DefaultMaxTotal + 1, Take: core.DefaultK + 1})
					if err != nil {
						t.Fatal(err)
					}
					for j, hit := range wants[i].Hits {
						want := page.Hits[j]
						if string(hit.Bytes) != string(want.Bytes) || hit.DisplayKey != want.DisplayKey || math.Float64bits(hit.Score) != math.Float64bits(want.Score) {
							t.Fatalf("core/store ranking differs owner=%d hit=%d", i, j)
						}
					}
				}
			}
			logBefore, err := testkit.CountTopicQueryLog(t.Context(), s)
			if err != nil {
				t.Fatal(err)
			}
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			durations := make([]time.Duration, samples)
			intervals := make([][2]time.Time, samples)
			var progressBefore, messagesBefore int64
			if load != nil {
				progressBefore = load.applied.Load()
				messagesBefore = load.messages.Load()
			}
			for i := range durations {
				owner := i % len(owners)
				intervals[i][0] = time.Now()
				page, err := read(owners[owner])
				intervals[i][1] = time.Now()
				durations[i] = intervals[i][1].Sub(intervals[i][0])
				if err != nil {
					t.Fatal(err)
				}
				tlxEqualBits(t, page, wants[owner])
			}
			runtime.ReadMemStats(&after)
			if tc.logged {
				logs, err := testkit.ReadQueryLog(t.Context(), s)
				if err != nil {
					t.Fatal(err)
				}
				if len(logs)-logBefore != samples {
					t.Fatalf("query logs added=%d want=%d", len(logs)-logBefore, samples)
				}
				preInsert, overhead := make([]time.Duration, samples), make([]time.Duration, samples)
				for i, row := range logs[logBefore:] {
					if !row.LatencyMS.Valid || row.Refused {
						t.Fatalf("missing latency or refused core query %d", i)
					}
					preInsert[i] = time.Duration(row.LatencyMS.Int64) * time.Millisecond
					overhead[i] = durations[i] - preInsert[i]
				}
				tlxPerfReport(t, tc.name+"/query-log-pre-insert", preInsert, 0, false)
				tlxPerfReport(t, tc.name+"/call-minus-pre-insert", overhead, 0, false)
			}
			if tc.concurrent {
				progress := load.applied.Load() - progressBefore
				messages := load.messages.Load() - messagesBefore
				writes, overlaps := 0, 0
				for _, tx := range rec.Records() {
					if tx.Kind != store.TopicTxWorker || !tx.Committed {
						continue
					}
					if tx.Began.Before(intervals[0][0]) || tx.Ended.After(intervals[samples-1][1]) {
						continue
					}
					writes++
					for _, interval := range intervals {
						if tx.Began.Before(interval[1]) && tx.Ended.After(interval[0]) {
							overlaps++
							break
						}
					}
				}
				batches, messageBatches := 0, 0
				for _, batch := range load.gate.Snapshot().Batches {
					if batch.Admitted.After(intervals[0][0]) && !batch.Completed.IsZero() && batch.Completed.Before(intervals[samples-1][1]) {
						switch batch.Kind {
						case embedgate.KindBacklog:
							batches++
						case embedgate.KindMessage:
							messageBatches++
						}
					}
				}
				pending, err := s.CountPending(t.Context(), coretype.PendingEmbed)
				if err != nil || pending.Done < int(messagesBefore+messages) || pending.Failed != 0 {
					t.Fatalf("message outcomes=%+v: %v", pending, err)
				}
				t.Logf("Topic lexical concurrent applied=%d messages=%d durable-messages-done=%d worker-write-commits=%d writes-overlapping-reads=%d completed-backlog-gate-batches=%d completed-message-gate-batches=%d", progress, messages, pending.Done, writes, overlaps, batches, messageBatches)
				if progress <= 0 || messages <= 0 || writes == 0 || overlaps == 0 || batches == 0 || messageBatches == 0 {
					t.Fatal("measured reads did not overlap committed Topic/message progress and shared-gate admissions")
				}
			}
			target := 120 * time.Millisecond
			if tc.concurrent || tc.logged {
				target = 200 * time.Millisecond
			}
			if tc.hybrid {
				target = time.Second
			}
			t.Logf("Topic lexical GC operation=%s collections=%d pause=%s allocated=%d mallocs=%d", tc.name, after.NumGC-before.NumGC, time.Duration(after.PauseTotalNs-before.PauseTotalNs), after.TotalAlloc-before.TotalAlloc, after.Mallocs-before.Mallocs)
			tlxPerfReport(t, tc.name, durations, target, shape == "release-shape")
		})
	}
}

func tlxPerfReport(t *testing.T, operation string, durations []time.Duration, target time.Duration, enforce bool) {
	t.Helper()
	sorted := slices.Clone(durations)
	slices.Sort(sorted)
	p95 := sorted[int(math.Ceil(0.95*float64(len(sorted))))-1]
	t.Logf("Topic lexical operation=%s samples=%d p50=%s p95=%s max=%s target=%s enforce=%t", operation, len(sorted), sorted[len(sorted)/2-1], p95, sorted[len(sorted)-1], target, enforce)
	if enforce && p95 > target {
		t.Errorf("Topic lexical %s p95=%s exceeds target=%s", operation, p95, target)
	}
}

type tlxPerfLoad struct {
	applied  atomic.Int64
	messages atomic.Int64
	gate     *embedgate.Gate
}

// A model upgrade retains all live FTS rows and old fake vectors. Only the
// worker's bounded production selection/outcome batches change state, keeping
// lexical results stable while exercising real writer and gate contention.
func tlxStartPerfLoad(t *testing.T, s *store.Store) *tlxPerfLoad {
	t.Helper()
	model := testkit.UpgradeFakeModelIDBeta
	if err := s.SetActiveModelID(t.Context(), model); err != nil {
		t.Fatal(err)
	}
	for i := range 1000 {
		external := fmt.Sprintf("bjes-message-%06d", i)
		payload, err := json.Marshal(struct {
			Source     string `json:"source"`
			ExternalID string `json:"external_id"`
		}{testkit.UpgradeCorpusSource, external})
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.InsertItem(t.Context(), coretype.Item{
			Source: testkit.UpgradeCorpusSource, ExternalID: external,
			Scope:     testkit.JSONLConversationRef(testkit.JSONLChannelOne),
			Timestamp: testkit.ContractEpoch.Add(time.Duration(i) * time.Second),
			Author:    testkit.JSONLBotOne, Text: testkit.TopicSemanticMeaning,
		}, store.PendingWork{Kind: coretype.PendingEmbed, PayloadJSON: string(payload)})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := s.RecordTopicModelAtUpgradeStart(t.Context(), model); err != nil {
		t.Fatal(err)
	}
	if changed, err := s.StartTopicReembedPhase(t.Context(), model); err != nil || !changed {
		t.Fatalf("start backlog=%t: %v", changed, err)
	}
	concepts, err := testkit.NewFakeConceptTable()
	if err != nil {
		t.Fatal(err)
	}
	// Match the gate's inference pacing with the deterministic fake. This is
	// workload pacing, not a sleep used to decide readiness or overlap.
	embedder, err := testkit.NewUpgradeFakeEmbedder(model, concepts, testkit.UpgradeFakeSlowEmbed(660*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	load := &tlxPerfLoad{gate: embedgate.New(embedgate.Options{})}
	wk, err := worker.NewTopicEmbed(worker.TopicEmbedOptions{Store: s, Embedder: embedder, Gate: load.gate})
	if err != nil {
		t.Fatal(err)
	}
	messages, err := worker.New(worker.Options{Store: s, Embedder: embedder, Gate: load.gate})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	first, done := make(chan struct{}), make(chan error, 1)
	messageWork, messageDone := make(chan struct{}, 1), make(chan error, 1)
	go func() {
		for {
			select {
			case <-ctx.Done():
				messageDone <- ctx.Err()
				return
			case <-messageWork:
				worked, err := messages.ProcessOne(ctx)
				if ctx.Err() != nil {
					messageDone <- ctx.Err()
					return
				}
				if err != nil {
					messageDone <- err
					return
				}
				if !worked {
					messageDone <- errors.New("message backfill unexpectedly empty")
					return
				}
				load.messages.Add(1)
			}
		}
	}()
	go func() {
		signaled := false
		for {
			stats, err := wk.Round(ctx)
			if ctx.Err() != nil {
				done <- ctx.Err()
				return
			}
			if err != nil {
				done <- err
				return
			}
			if stats.Inputs == 0 || stats.Applied != stats.Inputs || stats.Discarded != 0 || stats.Unavailable {
				done <- fmt.Errorf("backlog made no valid progress: %+v", stats)
				return
			}
			load.applied.Add(int64(stats.Applied))
			// One message attempt per observed Topic commit leaves gaps for
			// idle-only backlog admission. Both are production workers sharing
			// the same gate; a continuously open message stretch would, by
			// design, starve backlog rather than model interleaved progress.
			select {
			case messageWork <- struct{}{}:
			default:
			}
			if !signaled {
				close(first)
				signaled = true
			}
		}
	}()
	t.Cleanup(func() {
		cancel()
		for _, workerDone := range []<-chan error{done, messageDone} {
			select {
			case err := <-workerDone:
				if !errors.Is(err, context.Canceled) {
					t.Errorf("load worker: %v", err)
				}
			case <-time.After(time.Minute):
				t.Error("load worker did not stop")
			}
		}
		rec := testkit.ReadGateRecord(t, load.gate)
		testkit.CheckGate(t, rec, testkit.GateTopicChecks...)
		testkit.CheckGate(t, rec, testkit.GateTopicInputViolations)
	})
	select {
	case <-first:
	case err := <-done:
		// Preserve the terminal result for cleanup, which owns reaping it.
		done <- err
		t.Fatalf("backlog before first commit: %v", err)
	case <-time.After(time.Minute):
		t.Fatal("backlog worker did not commit its first batch")
	}
	return load
}
