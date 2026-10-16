//go:build release

package testkit

// SR-16.1's release-only Topic workload, preparation and observations. Timing
// work is serial because it shares the real query embedder. This file builds
// only the latency workload; SR-16.2 can reuse its plan and stopped-store API.
// The dataset owns one exact temporary directory, removed on cleanup and
// interrupt. See docs/architecture/topics.md and the testkit package comment.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
	"github.com/gabemahoney/recall/test/perf/drainrun"
)

// The full PF-1 workload and unchanged SR-16.1 targets. Counts are shared
// with acceptance, so no test file creates a smaller timing workload.
const (
	TopicPerfSeed               uint64 = 20261016
	TopicPerfOwners                    = TopicReleaseOwnerCount
	TopicPerfTopicsPerOwner            = config.DefaultTopicsMaxTopics
	TopicPerfValuesPerTopic            = 250
	TopicPerfAliasesPerTopic           = 2
	TopicPerfValuesPerOwner            = TopicPerfTopicsPerOwner * TopicPerfValuesPerTopic
	TopicPerfTotalValues               = TopicPerfOwners * TopicPerfValuesPerOwner
	TopicPerfChurnRounds               = 4
	TopicPerfMinSamples                = 100
	TopicPerfDestructiveSamples        = 20
	TopicPerfStatusSamples             = 100
	TopicPerfQueryMaxBytes             = 200
	TopicPerfPercentile                = 95
	TopicPerfOperationP95              = 200 * time.Millisecond
	TopicPerfMergeP95                  = time.Second
	TopicPerfSearchP95                 = time.Second
	TopicPerfHoldP95                   = 200 * time.Millisecond
	TopicPerfWait                      = 30 * time.Minute
	TopicPerfCallTimeout               = TopicSessionCallTimeout
	TopicPerfStartupTimeout            = 15 * time.Second
	TopicPerfPoll                      = 25 * time.Millisecond
	TopicPerfWithin                    = "within-topic"
	TopicPerfAcross                    = "across-topics"
	TopicPerfNoCleanup                 = "no-cleanup"
	TopicPerfHeldCleanup               = "held-cleanup"
	TopicPerfAfterChurn                = "after-churn"
	TopicPerfWrites                    = "writes"
	TopicPerfQuery                     = "The team reviewed clear observations and prepared a report"
	TopicPerfExtraAlias                = "Example additional research reference"
	TopicPerfFirstTopic                = 0
	TopicPerfSecondTopic               = 1
	TopicPerfLastValue                 = TopicPerfValuesPerTopic - 1
	TopicPerfOneValue                  = 1
	TopicPerfMergedKeys                = 2 * (TopicPerfAliasesPerTopic + 1)

	// Conservative byte projection: value and lexical copies, current vectors,
	// bookkeeping, plus unreclaimed space for FOUR complete vector re-seeds
	// and a WAL/query-log allowance. This is a preflight estimate, not evidence
	// of measured disk use. It is intentionally named for the operator's check.
	TopicPerfDatasetBytes       uint64 = TopicPerfTotalValues * (TopicReleaseValueBytes*4 + store.EmbeddingDim*4 + 512)
	TopicPerfChurnHeadroomBytes uint64 = TopicPerfChurnRounds * TopicPerfTotalValues * (store.EmbeddingDim*4 + 512)
	TopicPerfProjectionBytes           = TopicPerfDatasetBytes + TopicPerfChurnHeadroomBytes + 512*1024*1024
)

var TopicPerfScopes = []string{TopicPerfWithin, TopicPerfAcross}
var TopicPerfSearchModes = []string{core.TopicSearchModeSemantic, core.TopicSearchModeHybrid}

// TopicPerfTopic is a deterministic plan, not stored state. ValueBase makes
// values disjoint across Topics AND owners; a merge never collapses duplicates.
type TopicPerfTopic struct {
	Key       string
	Aliases   []string
	ValueBase int
}

func (p TopicPerfTopic) Values() []string {
	values := make([]string, TopicPerfValuesPerTopic)
	for i := range values {
		values[i] = TopicReleaseValue(p.ValueBase + i)
	}
	return values
}

type TopicPerfOwner struct {
	Owner  string
	Topics []TopicPerfTopic
	Bytes  int64
}

type TopicPerfPlan struct {
	Seed   uint64
	Owners []TopicPerfOwner
}

// PlanTopicPerf is pure, fixed-seed and independent of any model or database.
// Existing English value and placeholder identity builders supply the text.
func PlanTopicPerf(seed uint64) TopicPerfPlan {
	p := TopicPerfPlan{Seed: seed}
	for i, owner := range TopicReleaseOwners() {
		o := TopicPerfOwner{Owner: owner}
		for j := 0; j < TopicPerfTopicsPerOwner; j++ {
			topic := TopicPerfTopic{Key: TopicReleaseKey(j), ValueBase: int(seed%1000000) + (i*TopicPerfTopicsPerOwner+j)*TopicPerfValuesPerTopic}
			for k := 0; k < TopicPerfAliasesPerTopic; k++ {
				topic.Aliases = append(topic.Aliases, fmt.Sprintf("Example research reference %03d section %d", j, k))
			}
			o.Bytes += int64(len(topic.Key))
			for _, alias := range topic.Aliases {
				o.Bytes += int64(len(alias))
			}
			for _, value := range topic.Values() {
				o.Bytes += int64(len(value))
			}
			o.Topics = append(o.Topics, topic)
		}
		p.Owners = append(p.Owners, o)
	}
	return p
}

func init() {
	AllTopicFixtureLiterals = append(AllTopicFixtureLiterals, TopicPerfQuery, TopicPerfExtraAlias, "Example research reference", "Example note number")
	for j := 0; j < TopicPerfTopicsPerOwner; j++ {
		AllTopicFixtureLiterals = append(AllTopicFixtureLiterals, TopicReleaseKey(j))
		for k := 0; k < TopicPerfAliasesPerTopic; k++ {
			AllTopicFixtureLiterals = append(AllTopicFixtureLiterals, fmt.Sprintf("Example research reference %03d section %d", j, k))
		}
	}
}

// TopicPerfDataset owns preparation and in-process records. The serving handle
// remains with the caller, which closes it before each stopped-store mutation.
type TopicPerfDataset struct {
	Dir, StateDir, CleanupGate string
	Plan                       TopicPerfPlan
	Context                    context.Context
	cancel                     context.CancelFunc
	mu                         sync.Mutex
	serve                      *ReleaseHarness
	records                    []store.TopicTxStats
	// Ceiling includes obsolete rows that restoration can leave until cleanup.
	// The record intentionally carries no owner identity; all owners' indexed
	// background reads are bounded by the largest possible stored population.
	BackgroundReadCeiling int64
}

// CheckTopicPerfDisk must precede fixture/temp creation. Both the existing
// floor and the watchdog include the full dataset and unreclaimed churn.
func CheckTopicPerfDisk(tb testing.TB, parent string) error {
	tb.Helper()
	disk, err := drainrun.StatfsUsage(parent)
	if err != nil {
		return err
	}
	required := drainrun.FloorBytes + TopicPerfProjectionBytes
	line := fmt.Sprintf("free=%s floor=%s dataset=%s four-reseed-headroom=%s projection=%s required=%s", gib(disk.Free), gib(drainrun.FloorBytes), gib(TopicPerfDatasetBytes), gib(TopicPerfChurnHeadroomBytes), gib(TopicPerfProjectionBytes), gib(required))
	if disk.Free < required {
		return fmt.Errorf("Topic perf: insufficient disk: %s", line)
	}
	if disk.Total > 0 && disk.Total >= disk.Free {
		used := 100 * float64(disk.Total-disk.Free+TopicPerfProjectionBytes) / float64(disk.Total)
		if used > drainrun.WatchdogPercent {
			return fmt.Errorf("Topic perf: projected use %.1f%% exceeds watchdog %.0f%%: %s", used, drainrun.WatchdogPercent, line)
		}
	}
	tb.Logf("Topic perf disk: %s", line)
	return nil
}

// NewTopicPerfDataset checks required endpoints and disk before creating any
// fixture, then owns exactly one directory with failure/interrupt cleanup.
func NewTopicPerfDataset(tb testing.TB) *TopicPerfDataset {
	tb.Helper()
	for _, key := range ReleaseEndpointEnvVars {
		if _, err := requiredEnv(key); err != nil {
			tb.Fatal(err)
		}
	}
	if err := CheckTopicPerfDisk(tb, os.TempDir()); err != nil {
		tb.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if deadline, ok := tb.(interface{ Deadline() (time.Time, bool) }); ok {
		if at, yes := deadline.Deadline(); yes {
			cancel()
			ctx, cancel = context.WithDeadline(context.Background(), at.Add(-visibilityPerfDeadlineMargin))
		}
	}
	d := &TopicPerfDataset{Context: ctx, cancel: cancel, Plan: PlanTopicPerf(TopicPerfSeed), BackgroundReadCeiling: TopicPerfValuesPerOwner}
	var err error
	d.Dir, err = os.MkdirTemp("", "recall-topic-perf-")
	if err != nil {
		cancel()
		tb.Fatal(err)
	}
	_, stop := ownVisibilityPerfDir(tb, d.Dir, func() { cancel(); _ = d.Stop() })
	tb.Cleanup(func() { cancel(); _ = d.Stop(); stop() })
	d.StateDir = filepath.Join(d.Dir, "state")
	d.CleanupGate = filepath.Join(d.Dir, "cleanup-released")
	if err := os.Mkdir(d.StateDir, 0o700); err != nil {
		tb.Fatal(err)
	}
	d.checkPlan(tb)
	return d
}

func (d *TopicPerfDataset) checkPlan(tb testing.TB) {
	tb.Helper()
	if len(d.Plan.Owners) != TopicPerfOwners || TopicPerfValuesPerOwner != config.DefaultTopicsMaxValues || len(TopicPerfQuery) > TopicPerfQueryMaxBytes {
		tb.Fatal("Topic perf workload constants disagree with default caps/query bound")
	}
	for _, owner := range d.Plan.Owners {
		folded := map[string]bool{}
		if len(owner.Topics) != TopicPerfTopicsPerOwner || owner.Bytes > config.DefaultTopicsMaxStorageBytes {
			tb.Fatal("Topic perf owner workload/cap mismatch")
		}
		for _, topic := range owner.Topics {
			keyBytes := 0
			for _, written := range append([]string{topic.Key}, topic.Aliases...) {
				key, err := topickey.Parse("key", written)
				if err != nil || folded[key.Folded] || len(written) > config.DefaultTopicsMaxKeyBytes {
					tb.Fatalf("Topic perf keys invalid, colliding or oversized: %v", err)
				}
				folded[key.Folded] = true
				keyBytes += len(written) + 1
			}
			callBytes := 0
			for _, value := range topic.Values() {
				callBytes += len(value)
				if len(value) > TopicReleaseValueBytes || len(value)+keyBytes+core.TopicEmbeddingOverhead > core.TopicEmbeddingBound {
					tb.Fatal("Topic perf value exceeds workload/embedding bound")
				}
			}
			if callBytes > core.TopicPerCallLimit {
				tb.Fatal("Topic perf add exceeds per-call UTF-8 byte limit")
			}
		}
	}
}

// Deployment is a seven-owner connector deployment at DEFAULT Topic caps.
// No message work is queued; query logging remains at its production default.
func (d *TopicPerfDataset) Deployment(tb testing.TB) (ReleaseHarnessOptions, SurfaceCaller) {
	tb.Helper()
	connectors := ConnectorsSingleDisabled(filepath.Join(d.Dir, "source.jsonl"))
	visibility := VisibilityEnforced()
	secret := NewAdminSecret(tb)
	return ReleaseHarnessOptions{StateDir: d.StateDir, Connectors: &connectors, Visibility: &visibility,
		Secrets: &SecretsFixture{AdminSecret: secret, ConfigHome: filepath.Join(d.Dir, "config")}, BeforeStart: SeedTopicReleaseOwners,
		ReadinessTimeout: TopicPerfStartupTimeout, ExtraEnv: []string{TopicCleanupHoldEnv(d.CleanupGate)}}, CallerEnv(topicReleaseCallerEnv, secret.Reveal())
}

// Track makes the serving process part of interrupt cleanup, without taking
// directory ownership away from this dataset.
func (d *TopicPerfDataset) Track(h *ReleaseHarness) { d.mu.Lock(); d.serve = h; d.mu.Unlock() }
func (d *TopicPerfDataset) Stop() error {
	d.mu.Lock()
	h := d.serve
	d.mu.Unlock()
	if h == nil {
		return nil
	}
	return h.Close()
}

// WithStoppedStore closes and reaps h before opening its test-owned store.
// It never opens a runtime/worker, writes model config, or records a model.
// Both model config bytes and recorded embedding state must survive unchanged.
func (d *TopicPerfDataset) WithStoppedStore(tb testing.TB, h *ReleaseHarness, work func(context.Context, *store.Store, core.Deployment)) {
	tb.Helper()
	if h == nil || h.StateDir != d.StateDir {
		tb.Fatal("Topic perf requires its own started harness")
	}
	if err := h.Close(); err != nil {
		tb.Fatal(err)
	}
	before, err := os.ReadFile(config.ModelConfigPath(d.StateDir))
	if err != nil {
		tb.Fatal(err)
	}
	state := TopicEmbeddingSnapshot(tb, d.StateDir)
	if state.CurrentModel == "" || state.CurrentModel != h.TEIModelID {
		tb.Fatal("Topic perf requires serve's recorded current real model")
	}
	s, err := store.Open(d.StateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	rec := RecordTopicTx(tb, s)
	defer func() { d.records = append(d.records, rec.Records()...) }()
	dep, err := core.ResolveTopicDeploymentStateDir(d.Context, d.StateDir)
	if err != nil {
		tb.Fatal(err)
	}
	if h.Secrets == nil {
		tb.Fatal("Topic perf harness missing test secret")
	}
	dep.AdminSecret = config.ClassifyAdminSecret(h.Secrets.AdminSecret.Reveal())
	work(d.Context, s, dep)
	after, err := os.ReadFile(config.ModelConfigPath(d.StateDir))
	if err != nil {
		tb.Fatal(err)
	}
	afterState, err := s.ReadTopicEmbeddingState(d.Context)
	if err != nil || !bytes.Equal(before, after) || !reflect.DeepEqual(state, afterState) {
		tb.Fatalf("Topic perf preparation mutated model provenance/config: %v", err)
	}
}

// Build seeds the full workload once, after the real first serve has stopped.
// Every add contains one Topic's 250 values, followed by its two final aliases
// through core; only then are current-key/current-model unit vectors recorded.
func (d *TopicPerfDataset) Build(tb testing.TB, h *ReleaseHarness) {
	tb.Helper()
	d.WithStoppedStore(tb, h, func(ctx context.Context, s *store.Store, dep core.Deployment) {
		for _, owner := range d.Plan.Owners {
			for _, topic := range owner.Topics {
				d.buildTopic(tb, ctx, s, dep, h, owner.Owner, topic)
			}
		}
	})
}

func (d *TopicPerfDataset) buildTopic(tb testing.TB, ctx context.Context, s *store.Store, dep core.Deployment, h *ReleaseHarness, owner string, topic TopicPerfTopic) {
	tb.Helper()
	opts := []core.TopicOption{core.WithTopicDeployment(dep), core.WithTopicQueryLogging(false)}
	seed := TopicCoreSeed{Key: topic.Key, Values: TopicAddBytes(topic.Values()...)}
	res, err := core.TopicAdd(ctx, s, topicCoreSeedRequest(h.Secrets.AdminSecret.Reveal(), owner, seed), opts...)
	checkTopicCoreSeed(tb, seed, res, err)
	if !res.Created {
		tb.Fatal("Topic perf restoration must create a fresh Topic")
	}
	input := core.NewTopicAliasInput()
	for _, alias := range topic.Aliases {
		input.AddItem([]byte(alias))
	}
	req := core.TopicAliasAddRequest{TopicRequest: core.TopicRequest{Caller: core.DeclareCaller(h.Secrets.AdminSecret.Reveal()), Owner: owner, OwnerSupplied: true}, Key: topic.Key, KeySupplied: true, Aliases: input}
	aliases, err := core.TopicAliasAdd(ctx, s, req, opts...)
	if err != nil || !aliases.Found || !slices.Equal(aliases.Outcomes, TopicAddedOutcomes(TopicPerfAliasesPerTopic)) {
		tb.Fatalf("Topic perf final aliases: %+v %v", aliases, err)
	}
	d.seedTopic(tb, ctx, s, owner, topic, false)
}

func (d *TopicPerfDataset) seedTopic(tb testing.TB, ctx context.Context, s *store.Store, owner string, topic TopicPerfTopic, reseed bool) {
	tb.Helper()
	key, err := topickey.Parse("key", topic.Key)
	if err != nil {
		tb.Fatal(err)
	}
	page, err := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: owner, FoldedKey: key.Folded, AfterPosition: -1, Limit: TopicPerfValuesPerTopic + 1})
	if err != nil || !page.Found || page.More || len(page.Values) != TopicPerfValuesPerTopic || !slices.Equal(page.Aliases, topic.Aliases) {
		tb.Fatalf("Topic perf vector seed requires exact Topic shape: %+v %v", page, err)
	}
	numbers := make([]int64, len(page.Values))
	for i, value := range page.Values {
		numbers[i], err = s.TestOnlyResolveTopicValueNumber(ctx, owner, page.TopicNumber, value.Position, value.Bytes)
		if err != nil {
			tb.Fatal(err)
		}
	}
	state, err := s.ReadTopicEmbeddingState(ctx)
	if err != nil {
		tb.Fatal(err)
	}
	in := store.TopicVectorSeed{Owner: owner, Model: state.CurrentModel, ValueNumbers: numbers, Vector: func(n int64) []float32 {
		// A signed coordinate basis is an exact unit vector. Its seed/number
		// mixing is deterministic and avoids a heap-sized vector lookup table.
		v := make([]float32, store.EmbeddingDim)
		x := uint64(n)*0x9e3779b97f4a7c15 ^ d.Plan.Seed
		v[x%uint64(len(v))] = 1
		if x&(1<<63) != 0 {
			v[x%uint64(len(v))] = -1
		}
		return v
	}}
	if reseed {
		_, err = s.TestOnlyReseedTopicVectors(ctx, in)
	} else {
		_, err = s.TestOnlySeedTopicVectors(ctx, in)
	}
	if err != nil {
		tb.Fatal(err)
	}
}

// Reseed replaces EVERY live vector once via point delete/insert. The caller
// invokes this four times on the stopped serve before restarting cleanup.
func (d *TopicPerfDataset) Reseed(tb testing.TB, h *ReleaseHarness) {
	tb.Helper()
	d.WithStoppedStore(tb, h, func(ctx context.Context, s *store.Store, _ core.Deployment) {
		for _, owner := range d.Plan.Owners {
			for _, topic := range owner.Topics {
				d.seedTopic(tb, ctx, s, owner.Owner, topic, true)
			}
		}
	})
}

// RestoreDeleted rebuilds a deleted Topic safely while serve is stopped.
// Deleted physical rows/vectors remain untouched, so held cleanup still has
// positive awaiting-purge while the restored LIVE population is full.
func (d *TopicPerfDataset) RestoreDeleted(tb testing.TB, h *ReleaseHarness, ownerIndex, topicIndex int) {
	tb.Helper()
	o := d.Plan.Owners[ownerIndex]
	d.WithStoppedStore(tb, h, func(ctx context.Context, s *store.Store, dep core.Deployment) {
		d.buildTopic(tb, ctx, s, dep, h, o.Owner, o.Topics[topicIndex])
	})
	d.BackgroundReadCeiling = max(d.BackgroundReadCeiling, TopicPerfValuesPerOwner+TopicPerfValuesPerTopic)
}

// RestoreMerged removes the merged Topic through core before recreating the
// original disjoint pair. Synthetic seeding never races an embedding worker.
func (d *TopicPerfDataset) RestoreMerged(tb testing.TB, h *ReleaseHarness, ownerIndex int) {
	tb.Helper()
	o := d.Plan.Owners[ownerIndex]
	d.WithStoppedStore(tb, h, func(ctx context.Context, s *store.Store, dep core.Deployment) {
		req := CoreTopicDeleteRequest(core.DeclareCaller(o.Owner), o.Topics[TopicPerfFirstTopic].Key)
		res, err := core.TopicDelete(ctx, s, req, core.WithTopicDeployment(dep), core.WithTopicQueryLogging(false))
		if err != nil || !res.Found || res.ValuesRemoved != 2*TopicPerfValuesPerTopic {
			tb.Fatalf("Topic perf remove merged pair: %+v %v", res, err)
		}
		for _, topic := range o.Topics[:TopicPerfSecondTopic+1] {
			d.buildTopic(tb, ctx, s, dep, h, o.Owner, topic)
		}
	})
	d.BackgroundReadCeiling = max(d.BackgroundReadCeiling, TopicPerfValuesPerOwner+2*TopicPerfValuesPerTopic)
}

// AssertShape verifies the full logical population and current vectors,
// including aliases and exact value bytes, separately from purge expectations.
// It uses read-only store APIs and never repairs counters or embedding state.
func (d *TopicPerfDataset) AssertShape(tb testing.TB, h *ReleaseHarness, held bool) {
	tb.Helper()
	d.AssertNormalStart(tb, h)
	if _, err := os.Lstat(config.TopicsConfigPath(d.StateDir)); !errors.Is(err, os.ErrNotExist) {
		tb.Fatalf("Topic perf requires absent topics.yaml: %v", err)
	}
	state := TopicEmbeddingSnapshot(tb, d.StateDir)
	if state.CurrentModel != h.TEIModelID || len(state.ModelList) != 0 || state.StaleVectorModel != "" || state.Phase != store.TopicPhaseSteady {
		tb.Fatalf("Topic perf requires normal current-model startup: %+v", state)
	}
	s, err := store.OpenReadOnly(d.StateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	if active, found := ReadActiveModelIDFromDB(tb, s); !found || active != h.TEIModelID {
		tb.Fatal("Topic perf active model differs from resolved real model")
	}
	ctx, cancel := context.WithTimeout(d.Context, TopicPerfWait)
	defer cancel()
	counts, err := s.ReadTopicAdminStatus(ctx)
	if err != nil || counts.Pending != 0 || counts.Failed != 0 || counts.AwaitingReembed != 0 || counts.ReembedPhase != nil {
		tb.Fatalf("Topic perf embedding backlog must be drained: %+v %v", counts, err)
	}
	var purges int64
	for _, o := range d.Plan.Owners {
		usage, err := s.TopicUsage(ctx, o.Owner)
		if err != nil || usage.TopicsUsed != TopicPerfTopicsPerOwner || usage.ValuesUsed != TopicPerfValuesPerOwner || usage.BytesUsed != o.Bytes {
			tb.Fatalf("Topic perf full owner workload: %+v want bytes=%d %v", usage, o.Bytes, err)
		}
		for _, topic := range o.Topics {
			key, err := topickey.Parse("key", topic.Key)
			if err != nil {
				tb.Fatal(err)
			}
			page, err := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: o.Owner, FoldedKey: key.Folded, AfterPosition: -1, Limit: TopicPerfValuesPerTopic + 1})
			if err != nil || !page.Found || page.More || len(page.Values) != TopicPerfValuesPerTopic || page.DisplayKey != topic.Key || !slices.Equal(page.Aliases, topic.Aliases) {
				tb.Fatalf("Topic perf exact Topic/alias shape: count=%d aliases=%v err=%v", len(page.Values), page.Aliases, err)
			}
			for i, value := range page.Values {
				if string(value.Bytes) != TopicReleaseValue(topic.ValueBase+i) {
					tb.Fatal("Topic perf value bytes/order differ")
				}
			}
		}
		purge := TopicAwaitingPurge(tb, d.StateDir, o.Owner)
		tb.Logf("Topic perf awaiting purge owner=%s count=%d held=%t", o.Owner, purge.Count, held)
		if (held && purge.Count <= 0) || (!held && purge.Count != 0) {
			tb.Fatalf("Topic perf awaiting purge=%d held=%t", purge.Count, held)
		}
		purges += purge.Count
	}
	if got := TopicVectorCount(tb, d.StateDir, h.TEIModelID); got != TopicPerfTotalValues+purges {
		tb.Fatalf("Topic perf current-model vectors=%d want live=%d plus purge=%d", got, TopicPerfTotalValues, purges)
	}
	if missing := TopicMissingVectorCount(tb, d.StateDir); missing != 0 {
		tb.Fatalf("Topic perf missing recorded vectors=%d", missing)
	}
	for _, kind := range []coretype.PendingKind{coretype.PendingEmbed, coretype.PendingChunk} {
		pending, err := s.CountPending(ctx, kind)
		if err != nil || pending.Pending != 0 || pending.InProgress != 0 || pending.Failed != 0 {
			tb.Fatalf("Topic perf message work %s: %+v %v", kind, pending, err)
		}
	}
	if !held {
		if kind, yes := TopicCleanupOutstanding(tb, d.StateDir); yes {
			tb.Fatalf("Topic perf cleanup outstanding: %s", kind)
		}
	}
}

// AssertNormalStart reads the actual startup routing decision, rather than
// mistaking a quickly completed upgrade for a normal restart.
func (d *TopicPerfDataset) AssertNormalStart(tb testing.TB, h *ReleaseHarness) {
	tb.Helper()
	if h == nil || h.StateDir != d.StateDir || !strings.Contains(h.Output.String(), "recall serve: startup routing: normal (active=") {
		tb.Fatal("Topic perf measured serve did not take normal startup routing")
	}
}

// AssertTopics checks a destructive sample's complete input and restored
// contents without re-reading all other owners' values between every call.
// The global public predicates still require current vectors, not pending or
// key-stale values; the caller waits for cleanup/embedding before this read.
func (d *TopicPerfDataset) AssertTopics(tb testing.TB, ownerIndex int, topicIndices ...int) {
	tb.Helper()
	o := d.Plan.Owners[ownerIndex]
	s, err := store.OpenReadOnly(d.StateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithTimeout(d.Context, TopicPerfCallTimeout)
	defer cancel()
	status, err := s.ReadTopicOwnerStatus(ctx, o.Owner)
	if err != nil || status.Usage.ValuesUsed != TopicPerfValuesPerOwner || status.Usage.TopicsUsed != TopicPerfTopicsPerOwner || status.Usage.BytesUsed != o.Bytes || status.NotYetSearchable != 0 || status.AwaitingReembed != 0 {
		tb.Fatalf("Topic perf destructive owner premise: %+v %v", status, err)
	}
	for _, index := range topicIndices {
		topic := o.Topics[index]
		key, err := topickey.Parse("key", topic.Key)
		if err != nil {
			tb.Fatal(err)
		}
		page, err := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: o.Owner, FoldedKey: key.Folded, AfterPosition: -1, Limit: TopicPerfValuesPerTopic + 1})
		if err != nil || !page.Found || page.More || page.DisplayKey != topic.Key || len(page.Values) != TopicPerfValuesPerTopic || !slices.Equal(page.Aliases, topic.Aliases) {
			tb.Fatalf("Topic perf destructive Topic premise: values=%d aliases=%v %v", len(page.Values), page.Aliases, err)
		}
		for i, value := range page.Values {
			if string(value.Bytes) != TopicReleaseValue(topic.ValueBase+i) {
				tb.Fatal("Topic perf destructive exact values differ")
			}
		}
	}
}

// CheckReadResult checks the timed page's owner/key/value population, outside
// the timed interval. Search verifies full, distinct hits from the requested
// owner and scope, without allocating the owner's entire population per call.
func (d *TopicPerfDataset) CheckReadResult(ownerIndex int, req TopicRequest, res TopicResult) error {
	if err := CheckTopicPerfResult(req, res); err != nil {
		return err
	}
	o := d.Plan.Owners[ownerIndex]
	byKey := make(map[string]TopicPerfTopic, len(o.Topics))
	for _, topic := range o.Topics {
		byKey[topic.Key] = topic
	}
	switch req.Op {
	case TopicOpGet:
		topic, ok := byKey[res.Get.DisplayKey]
		if !ok || res.Get.DisplayKey != *req.Key || !slices.Equal(res.Get.Aliases, topic.Aliases) {
			return fmt.Errorf("get keys differ from measured owner's Topic")
		}
		for i, value := range res.Get.Results {
			if value.Value != TopicReleaseValue(topic.ValueBase+i) {
				return fmt.Errorf("get exact value/order differs")
			}
		}
	case TopicOpList:
		seen := map[string]bool{}
		for _, row := range res.List.Results {
			topic, ok := byKey[row.DisplayKey]
			if !ok || seen[row.DisplayKey] || row.Values != TopicPerfValuesPerTopic || !slices.Equal(row.Aliases, topic.Aliases) {
				return fmt.Errorf("list Topic/aliases/values differ")
			}
			seen[row.DisplayKey] = true
		}
	case TopicOpSearch:
		seen := map[string]bool{}
		for _, row := range res.Search.Results {
			topic, ok := byKey[row.DisplayKey]
			if !ok || (req.Key != nil && row.DisplayKey != *req.Key) {
				return fmt.Errorf("search hit outside owner/scope")
			}
			text, ok := strings.CutPrefix(row.Value, "Example note number ")
			if !ok {
				return fmt.Errorf("search value outside workload")
			}
			number, _, ok := strings.Cut(text, ".")
			n, err := strconv.Atoi(number)
			if !ok || err != nil || n < topic.ValueBase || n >= topic.ValueBase+TopicPerfValuesPerTopic || row.Value != TopicReleaseValue(n) || seen[row.Value] {
				return fmt.Errorf("search value outside owner's Topic or duplicated")
			}
			seen[row.Value] = true
		}
	}
	return nil
}

func TopicPerfTarget(req TopicRequest) time.Duration {
	if req.Op == TopicOpMerge {
		return TopicPerfMergeP95
	}
	if req.Op == TopicOpSearch && req.Mode != nil && *req.Mode != core.TopicSearchModeLexical {
		return TopicPerfSearchP95
	}
	return TopicPerfOperationP95
}

// WaitSettled uses a wall-clock backstop for all Topic embedding and cleanup,
// including chunk deletion/compaction. The held condition waits only embeddings.
func (d *TopicPerfDataset) WaitSettled(tb testing.TB, held bool) {
	tb.Helper()
	ctx, cancel := context.WithTimeout(d.Context, TopicPerfWait)
	defer cancel()
	var last string
	for {
		counts := TopicEmbeddingCounts(tb, d.StateDir)
		kind, cleanup := TopicCleanupOutstanding(tb, d.StateDir)
		last = fmt.Sprintf("pending=%d failed=%d awaiting=%d cleanup=%t kind=%s", counts.Pending, counts.Failed, counts.AwaitingReembed, cleanup, kind)
		if counts.Pending == 0 && counts.Failed == 0 && counts.AwaitingReembed == 0 && (held || !cleanup) {
			return
		}
		select {
		case <-ctx.Done():
			tb.Fatalf("Topic perf wait for drained embedding/cleanup (held=%t): %s: %v", held, last, ctx.Err())
		case <-time.After(TopicPerfPoll):
		}
	}
}

// ReadRequest describes one full first page. Query embedding is part of the
// real MCP call for semantic and hybrid modes, never precomputed by this kit.
func (d *TopicPerfDataset) ReadRequest(ownerIndex int, op TopicOp, mode, scope string) TopicRequest {
	key := d.Plan.Owners[ownerIndex].Topics[TopicPerfFirstTopic].Key
	r := TopicRequest{Op: op, K: TopicKArg(core.DefaultK), MaxTotal: TopicMaxTotalArg(core.DefaultK)}
	if op == TopicOpGet {
		r.Key = TopicKeyArg(key)
	}
	if op == TopicOpSearch {
		r.Text, r.Mode = TopicTextArg(TopicPerfQuery), TopicModeArg(mode)
		if scope == TopicPerfWithin {
			r.Key = TopicKeyArg(key)
		}
	}
	return r
}

// WriteRequest contains no admin targeting; the caller's session owns it.
func (d *TopicPerfDataset) WriteRequest(ownerIndex int, op TopicOp) TopicRequest {
	o := d.Plan.Owners[ownerIndex]
	topic := o.Topics[TopicPerfFirstTopic]
	r := TopicRequest{Op: op, Key: TopicKeyArg(topic.Key)}
	switch op {
	case TopicOpAdd, TopicOpRemove:
		// Re-added values append, so replacing the last preserves exact order.
		r.Values = []string{TopicReleaseValue(topic.ValueBase + TopicPerfLastValue)}
	case TopicOpAliasAdd, TopicOpAliasRemove:
		r.Aliases = []string{TopicPerfExtraAlias}
	case TopicOpMerge:
		r = TopicMergeReq(topic.Key, o.Topics[TopicPerfSecondTopic].Key)
	}
	return r
}

// CheckTopicPerfResult prevents fast empty/no-op calls becoming valid samples.
func CheckTopicPerfResult(req TopicRequest, res TopicResult) error {
	if res.Rejected() {
		return fmt.Errorf("%s rejected: %s", req.Op, res.ErrorText)
	}
	ok := false
	switch req.Op {
	case TopicOpGet:
		ok = res.Get != nil && res.Get.Found && len(res.Get.Results) == core.DefaultK
	case TopicOpList:
		ok = res.List != nil && len(res.List.Results) == core.DefaultK
	case TopicOpSearch:
		ok = res.Search != nil && len(res.Search.Results) == core.DefaultK
		if ok && *req.Mode != core.TopicSearchModeLexical {
			ok = res.Search.NotYetSearchable != nil && *res.Search.NotYetSearchable == 0
		}
	case TopicOpAdd:
		ok = res.Add != nil && !res.Add.Created && slices.Equal(res.Add.Outcomes, TopicAddedOutcomes(TopicPerfOneValue))
	case TopicOpRemove:
		ok = res.Remove != nil && res.Remove.Found && !res.Remove.Deleted && slices.Equal(res.Remove.Outcomes, TopicRemovedOutcomes(TopicPerfOneValue))
	case TopicOpAliasAdd:
		ok = res.AliasAdd != nil && res.AliasAdd.Found && slices.Equal(res.AliasAdd.Outcomes, TopicAddedOutcomes(TopicPerfOneValue))
	case TopicOpAliasRemove:
		ok = res.AliasRemove != nil && res.AliasRemove.Found && slices.Equal(res.AliasRemove.Outcomes, TopicRemovedOutcomes(TopicPerfOneValue))
	case TopicOpDelete:
		ok = res.Delete != nil && res.Delete.Found && res.Delete.ValuesRemoved == TopicPerfValuesPerTopic
	case TopicOpMerge:
		ok = res.Merge != nil && res.Merge.Outcome == core.TopicOutcomeMerged && res.Merge.ValuesMoved == TopicPerfValuesPerTopic && res.Merge.ValuesCollapsed == 0 && res.Merge.KeysMoved == TopicPerfAliasesPerTopic+1
	}
	if !ok {
		return fmt.Errorf("Topic perf %s returned an incorrect workload/page/outcome", req.Op)
	}
	return nil
}

// TopicPerfSample retains the exact RPC window for post-quiescence attribution.
type TopicPerfSample struct {
	Operation              TopicOp
	Condition, Mode, Scope string
	Timing                 TopicCallTiming
}

// TopicPerfCallHolds permits only foreground call kinds, and only complete
// spans inside an exact timed RPC window. Background and seeding never qualify.
func TopicPerfCallHolds(recs []store.TopicTxStats, sample TopicPerfSample) []time.Duration {
	var out []time.Duration
	for _, r := range recs {
		foreground := false
		switch r.Kind {
		case store.TopicTxVisibleCommit, store.TopicTxLease, store.TopicTxRenewal, store.TopicTxRelease, store.TopicTxStaging, store.TopicTxPublish, store.TopicTxMergeEnd:
			foreground = true
		}
		if foreground && !r.Began.Before(sample.Timing.Began) && !r.Ended.After(sample.Timing.Ended) {
			out = append(out, r.LockHold)
		}
	}
	return out
}

// CheckRecords consumes complete logs after all workers/processes have stopped.
// The per-kind maxima include background work; only deterministic limits and
// spacing are asserted here. SR-16.2 owns the absolute 250 ms ceiling.
func (d *TopicPerfDataset) CheckRecords(tb testing.TB, paths []string) []store.TopicTxStats {
	tb.Helper()
	var recs []store.TopicTxStats
	for _, path := range paths {
		part, err := ReadTopicTxLog(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		} // a normal start may write no Topic transaction
		if err != nil {
			tb.Fatal(err)
		}
		recs = append(recs, part...)
	}
	recs = SortTopicTxByBegin(append(recs, d.records...))
	if err := errors.Join(CheckTopicTxLimits(recs), CheckTopicTxSpacing(recs)); err != nil {
		tb.Fatal(err)
	}
	maxima := map[store.TopicTxKind]time.Duration{}
	for _, r := range recs {
		if r.ReadOnly && r.ValueRowsRead > d.BackgroundReadCeiling {
			tb.Fatalf("Topic perf indexed background read %s visited=%d stored-owner ceiling=%d", r.Kind, r.ValueRowsRead, d.BackgroundReadCeiling)
		}
		maxima[r.Kind] = max(maxima[r.Kind], r.LockHold)
	}
	kinds := make([]store.TopicTxKind, 0, len(maxima))
	for kind := range maxima {
		kinds = append(kinds, kind)
	}
	slices.Sort(kinds)
	for _, kind := range kinds {
		tb.Logf("Topic perf kind=%s max-hold=%s ceiling=%s (ceiling logged only)", kind, maxima[kind], store.TopicHoldLimit)
	}
	return recs
}

// TopicPerfStatus uses an existing initialized audience session. Whole-call
// time is logged only; the topics block/key-set presence is the deadline proof.
func TopicPerfStatus(ctx context.Context, session *MCPCallerSession, admin bool) (availability.Status, time.Duration, error) {
	var status availability.Status
	started := time.Now()
	call, err := session.CallTool(ctx, &sdk.CallToolParams{Name: mcpStatusToolName})
	elapsed := time.Since(started)
	if err != nil {
		return status, elapsed, session.Caller().redactErr(err)
	}
	if call.IsError {
		return status, elapsed, session.Caller().redactErr(fmt.Errorf("status tool error: %s", mcpTextOf(call)))
	}
	raw := []byte(mcpTextOf(call))
	var object map[string]json.RawMessage
	if err := json.Unmarshal(raw, &object); err != nil {
		return status, elapsed, err
	}
	var topics map[string]json.RawMessage
	if err := json.Unmarshal(object[StatusFieldTopics], &topics); err != nil {
		return status, elapsed, fmt.Errorf("status topics block absent/invalid within probe deadline: %w", err)
	}
	keys := TopicsStatusKeysOwner
	if admin {
		keys = TopicsStatusKeysAdmin
	}
	want := slices.Clone(keys)
	sort.Strings(want)
	got := make([]string, 0, len(topics))
	for key := range topics {
		got = append(got, key)
	}
	sort.Strings(got)
	if !slices.Equal(got, want) {
		return status, elapsed, fmt.Errorf("status topics audience keys=%v want=%v", got, want)
	}
	if err := json.Unmarshal(raw, &status); err != nil {
		return status, elapsed, err
	}
	if status.Upgrade != nil && status.Upgrade.InProgress {
		return status, elapsed, fmt.Errorf("Topic perf measured an upgrade start")
	}
	return status, elapsed, nil
}
