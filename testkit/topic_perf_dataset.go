//go:build release

package testkit

// SR-16.1 and SR-16.2's release-only Topic workloads and observations. Timing
// work is serial because it shares the real query embedder. This file builds
// the unchanged latency plan and the write-lock scenarios using its shared
// stopped-store API, plus the existing full-record vector-pass seed form.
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
	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
	"github.com/gabemahoney/recall/internal/topicwritecontrol"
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
	owned                      bool
	ownedDir                   string
	stopWork                   []func()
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
	return newTopicPerfDataset(tb, 0)
}

// A positive budget starts with this fixture, independently of time spent in
// earlier tests. Zero retains the suite-bound SR-16.1 measurement deadline.
func newTopicPerfDataset(tb testing.TB, budget time.Duration) *TopicPerfDataset {
	tb.Helper()
	tb.Setenv(topicwritecontrol.EnvVar, "")
	for _, key := range ReleaseEndpointEnvVars {
		if _, err := requiredEnv(key); err != nil {
			tb.Fatal(err)
		}
	}
	if err := CheckTopicPerfDisk(tb, os.TempDir()); err != nil {
		tb.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if budget > 0 {
		cancel()
		ctx, cancel = context.WithTimeout(context.Background(), budget)
	} else if deadline, ok := tb.(interface{ Deadline() (time.Time, bool) }); ok {
		if at, yes := deadline.Deadline(); yes {
			cancel()
			ctx, cancel = context.WithDeadline(context.Background(), at.Add(-visibilityPerfDeadlineMargin))
		}
	}
	d := &TopicPerfDataset{Context: ctx, cancel: cancel, Plan: PlanTopicPerf(TopicPerfSeed), BackgroundReadCeiling: TopicPerfValuesPerOwner, owned: true}
	var err error
	d.Dir, err = os.MkdirTemp("", "recall-topic-perf-")
	if err != nil {
		cancel()
		tb.Fatal(err)
	}
	_, stop := ownVisibilityPerfDir(tb, d.Dir, func() { cancel(); _ = d.Stop() })
	tb.Cleanup(func() { cancel(); _ = d.Stop(); stop() })
	d.StateDir = filepath.Join(d.Dir, "state")
	d.ownedDir = d.Dir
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
	stops := slices.Clone(d.stopWork)
	d.mu.Unlock()
	for i := len(stops) - 1; i >= 0; i-- {
		stops[i]()
	}
	if h == nil {
		return nil
	}
	return h.Close()
}

// OwnStopWork joins auxiliary test workers before the owned directory's
// interrupt/failure removal. The stop must be safe to invoke more than once.
func (d *TopicPerfDataset) OwnStopWork(stop func()) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.stopWork = append(d.stopWork, stop)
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
		d.buildPlan(tb, ctx, s, dep, h)
	})
}

func (d *TopicPerfDataset) buildPlan(tb testing.TB, ctx context.Context, s *store.Store, dep core.Deployment, h *ReleaseHarness) {
	for _, owner := range d.Plan.Owners {
		for _, topic := range owner.Topics {
			d.buildTopic(tb, ctx, s, dep, h, owner.Owner, topic)
		}
	}
}

func (d *TopicPerfDataset) buildTopic(tb testing.TB, ctx context.Context, s *store.Store, dep core.Deployment, h *ReleaseHarness, owner string, topic TopicPerfTopic) {
	tb.Helper()
	opts := []core.TopicOption{core.WithTopicDeployment(dep), core.WithTopicQueryLogging(false)}
	key, parseErr := topickey.Parse("key", topic.Key)
	if parseErr != nil {
		tb.Fatal(parseErr)
	}
	prior, readErr := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: owner, FoldedKey: key.Folded, AfterPosition: -1, Limit: 1})
	if readErr != nil || prior.Found {
		tb.Fatalf("restoration requires an absent key: %+v %v", prior, readErr)
	}
	seed := TopicCoreSeed{Key: topic.Key, Values: TopicAddBytes(topic.Values()...)}
	res, err := core.TopicAdd(ctx, s, topicCoreSeedRequest(h.Secrets.AdminSecret.Reveal(), owner, seed), opts...)
	checkTopicCoreSeed(tb, seed, res, err)
	input := core.NewTopicAliasInput()
	for _, alias := range topic.Aliases {
		input.AddItem([]byte(alias))
	}
	req := core.TopicAliasAddRequest{TopicRequest: core.TopicRequest{Caller: core.DeclareCaller(h.Secrets.AdminSecret.Reveal()), Owner: owner, OwnerSupplied: true}, Key: topic.Key, KeySupplied: true, Aliases: input}
	aliases, err := core.TopicAliasAdd(ctx, s, req, opts...)
	if err != nil || !slices.Equal(aliases.Outcomes, TopicSetOutcomes(TopicPerfAliasesPerTopic)) {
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
		key, parseErr := topickey.Parse("key", o.Topics[TopicPerfFirstTopic].Key)
		if parseErr != nil {
			tb.Fatal(parseErr)
		}
		before, readErr := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: o.Owner, FoldedKey: key.Folded, AfterPosition: -1, Limit: 2*TopicPerfValuesPerTopic + 1})
		if readErr != nil || !before.Found || before.More || len(before.Values) != 2*TopicPerfValuesPerTopic {
			tb.Fatalf("merged restoration premise: %+v %v", before, readErr)
		}
		expected := slices.Concat(o.Topics[TopicPerfFirstTopic].Values(), o.Topics[TopicPerfSecondTopic].Values())
		for i, v := range before.Values {
			if string(v.Bytes) != expected[i] {
				tb.Fatal("merged restoration exact values differ")
			}
		}
		req := CoreTopicDeleteRequest(core.DeclareCaller(o.Owner), o.Topics[TopicPerfFirstTopic].Key)
		res, err := core.TopicDelete(ctx, s, req, core.WithTopicDeployment(dep), core.WithTopicQueryLogging(false))
		if err != nil || res.State != core.TopicStateAbsent {
			tb.Fatalf("Topic perf remove merged pair: %+v %v", res, err)
		}
		after, readErr := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: o.Owner, FoldedKey: key.Folded, AfterPosition: -1, Limit: 1})
		if readErr != nil || after.Found {
			tb.Fatalf("merged restoration delete effect: %+v %v", after, readErr)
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
			key := row.DisplayKey
			if req.Key != nil {
				if row.DisplayKey != "" {
					return fmt.Errorf("scoped search hit has a display key")
				}
				key = *req.Key
			}
			topic, ok := byKey[key]
			if !ok {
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

// CheckTopicPerfResult checks the public result. Mutation samples additionally
// require CheckTopicPerfMutation over independent reads outside their interval.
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
		ok = res.Add != nil && slices.Equal(res.Add.Outcomes, TopicStoredOutcomes(len(req.Values)+len(req.Input.Items)))
	case TopicOpRemove:
		ok = res.Remove != nil && slices.Equal(res.Remove.Outcomes, TopicNotStoredOutcomes(len(req.Values)+len(req.Input.Items)))
	case TopicOpAliasAdd:
		ok = res.AliasAdd != nil && slices.Equal(res.AliasAdd.Outcomes, TopicSetOutcomes(len(req.Aliases)+len(req.AliasInput.Items)))
	case TopicOpAliasRemove:
		ok = res.AliasRemove != nil && slices.Equal(res.AliasRemove.Outcomes, TopicNotSetOutcomes(len(req.Aliases)+len(req.AliasInput.Items)))
	case TopicOpDelete:
		ok = res.Delete != nil && res.Delete.State == core.TopicStateAbsent
	case TopicOpMerge:
		ok = res.Merge != nil && res.Merge.Outcome == core.TopicOutcomeMerged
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

// TopicLockScenario identifies a foreground fixture; identities and text remain
// in testkit, while acceptance names only these handles and shared constants.
type TopicLockScenario int

const (
	TopicLockDelete TopicLockScenario = iota
	TopicLockMergeIntoSmall
	TopicLockMergeIntoLarge
	TopicLockAlias
	TopicLockMaxKeys
	TopicLockInlineAdd
	TopicLockStagedAdd
	TopicLockKilledAdd
	TopicLockEndDelete
	topicLockFiller
	TopicLockMergeCompletion
	TopicLockChurnAnchor
	topicLockScenarioCount
	TopicLockChangeOwner            = 0
	TopicLockRemovalOwner           = 1
	TopicLockAnchorChunks           = (TopicLockValues + store.TopicChunkSlots - 1) / store.TopicChunkSlots
	TopicLockAnchorValues           = (TopicLockValues+store.TopicChunkSlots-2)/(store.TopicChunkSlots-1) + 1
	TopicLockProjectionBytes uint64 = TopicPerfProjectionBytes + 3*TopicPerfDatasetBytes + 1024*1024*1024
	// The failed gate consumed over 50 minutes before reaching the four
	// full-owner replacement rounds and three full-population vector passes.
	// Allow two hours from fixture creation for that unchanged workload. This
	// is a provisional safety budget, to reconcile after a complete real run;
	// the Makefile's outer suite timeout also reserves time for other tests.
	TopicLockFixtureTimeout = 2 * time.Hour
)

// TopicLockHandle records the actual owner-local Topic number after seeding.
// A merge's OtherKey names its source; Values includes both sides.
type TopicLockHandle struct {
	Owner, Key, OtherKey string
	Number               int64
	Values               int
}

// TopicLockDataset extends the unchanged seven-owner SR-16.1 plan. Every live
// initial value has a recorded vector at its final keys/current real model.
// The same stopped-store seeder also restores the complete pass population.
type TopicLockDataset struct {
	*TopicPerfDataset
	Handles          map[TopicLockScenario]TopicLockHandle
	TxPath           string
	InitialVectors   int64
	PassStartVectors int64
	StaleValues      int64
	gatePaths        []string
}

// CheckTopicLockDisk checks floor PLUS the full projection before any fixture
// or directory creation; it makes no live-state read and creates nothing.
func CheckTopicLockDisk(tb testing.TB, parent string) error {
	tb.Helper()
	u, err := drainrun.StatfsUsage(parent)
	if err != nil {
		return err
	}
	required := drainrun.FloorBytes + TopicLockProjectionBytes
	line := fmt.Sprintf("free=%s floor=%s projection=%s required=%s", gib(u.Free), gib(drainrun.FloorBytes), gib(TopicLockProjectionBytes), gib(required))
	if u.Free < required {
		return fmt.Errorf("Topic write-lock disk shortfall: %s", line)
	}
	if u.Total > 0 && u.Total >= u.Free && 100*float64(u.Total-u.Free+TopicLockProjectionBytes)/float64(u.Total) > drainrun.WatchdogPercent {
		return fmt.Errorf("Topic write-lock projected use %.2f%% exceeds disk watchdog %.2f%% (total=%s): %s", 100*float64(u.Total-u.Free+TopicLockProjectionBytes)/float64(u.Total), drainrun.WatchdogPercent, gib(u.Total), line)
	}
	tb.Logf("Topic write-lock disk: %s", line)
	return nil
}

// NewTopicLockDataset owns exactly the base dataset's directory and inherits
// its joined process, failure and interrupt cleanup. No global scratch is used.
func NewTopicLockDataset(tb testing.TB) *TopicLockDataset {
	tb.Helper()
	tb.Setenv(topicwritecontrol.EnvVar, "")
	if err := CheckTopicLockDisk(tb, os.TempDir()); err != nil {
		tb.Fatal(err)
	}
	d := newTopicPerfDataset(tb, TopicLockFixtureTimeout)
	// In-process seed records are collected by the existing observer. Strip a
	// shell's file override so it cannot write outside this owned directory;
	// every child receives the one explicit owned file through Deployment.
	tb.Setenv(store.TopicTxLogEnvVar, "")
	ReleaseTopicCleanupHold(tb, d.CleanupGate)
	return &TopicLockDataset{TopicPerfDataset: d, Handles: map[TopicLockScenario]TopicLockHandle{}, TxPath: filepath.Join(d.Dir, "topic-lock-transactions.log")}
}

// Deployment retains all existing model/config/secret files across restarts.
// Its raised owner/storage caps leave space for the independent worst cases;
// byte caps and embedding bound retain the production defaults.
func (d *TopicLockDataset) Deployment(tb testing.TB) (ReleaseHarnessOptions, SurfaceCaller) {
	opts, admin := d.TopicPerfDataset.Deployment(tb)
	caps := TopicsConfigDefaults()
	caps.MaxTopics *= int64(topicLockScenarioCount)
	caps.MaxValues *= int64(topicLockScenarioCount)
	caps.MaxStorageBytes *= int64(topicLockScenarioCount)
	fixture := TopicsConfigOfCaps(caps)
	opts.TopicsConfig = &fixture
	opts.ExtraEnv = []string{
		store.TopicTxLogEnvVar + "=" + d.TxPath,
		TopicCleanupHoldEnv(d.CleanupGate),
		store.TopicLeaseTTLEnvVar + "=" + TopicStoreLeaseTTLValue(store.TopicLeasePeriod),
		core.TopicPauseBeforePublishEnvVar + "=",
		config.QueryLogEnvVar + "=" + config.QueryLogOn,
	}
	return opts, admin
}

// StartServe registers a new/restarted child atomically with directory
// ownership. Interrupt removal waits for an in-progress start to register and
// then joins that child, so it cannot recreate files after exact-path removal.
func (d *TopicLockDataset) StartServe(tb testing.TB, initial *ReleaseHarness, opts ReleaseHarnessOptions) (*ReleaseHarness, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := d.Context.Err(); err != nil {
		return nil, err
	}
	gatePath := filepath.Join(d.ownedDir, fmt.Sprintf("topic-lock-gate-%d.log", len(d.gatePaths)))
	d.gatePaths = append(d.gatePaths, gatePath)
	opts.ExtraEnv = append(slices.Clone(opts.ExtraEnv), embedgate.EnvLog+"="+gatePath)
	var h *ReleaseHarness
	var err error
	if initial == nil {
		h, err = StartReleaseServe(tb, opts)
	} else {
		h, err = RestartTopicReleaseServe(tb, initial, opts)
	}
	if h != nil {
		d.serve = h
	}
	return h, err
}

// WithStoppedStore serializes stopped seeding against interrupt removal. The
// shared base helper closes its handle before the ownership guard is released.
func (d *TopicLockDataset) WithStoppedStore(tb testing.TB, h *ReleaseHarness, work func(context.Context, *store.Store, core.Deployment)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.TopicPerfDataset.WithStoppedStore(tb, h, work)
}

// TopicLockValuesOf returns exact, distinct byte-sized values. The large
// Topics use the same English builder as SR-16.1; short/inline payloads derive
// their lengths from the named SR-16.2 sizes and carry disjoint number prefixes.
func TopicLockValuesOf(scenario TopicLockScenario) []string {
	count, size := TopicLockValues, TopicReleaseValueBytes
	switch scenario {
	case TopicLockInlineAdd:
		count, size = TopicLockInlineAddValues, TopicLockInlineValueBytes
	case TopicLockStagedAdd, TopicLockKilledAdd:
		size = TopicLockSmallValueBytes
	case TopicLockMaxKeys:
		return []string{string(TopicAliasFullSetOf().Value)}
	case TopicLockEndDelete:
		count = TopicLockEndValues
	case topicLockFiller:
		count = store.TopicChunkSlots
	case TopicLockChurnAnchor:
		count = TopicLockAnchorValues
	case TopicLockMergeCompletion:
		count = TopicLockMergeOne
	}
	out := make([]string, count)
	for i := range out {
		n := (int(scenario)+1)*TopicLockValues + i
		if size == TopicReleaseValueBytes {
			text := TopicReleaseValue(n)
			out[i] = text + strings.Repeat(" ", size-len(text))
			continue
		}
		prefix := fmt.Sprintf("Example note number %08d. ", n)
		text := prefix + strings.Repeat("The team reviewed the evidence. ", size)
		out[i] = text[:size]
	}
	return out
}

// Build first reuses SR-16.1's exact 7x100x250 seeding. Extra foreground
// Topics use the authorized seed forms, then record every current-key vector.
// The killed-add Topic starts with collision padding from SeedTopicReadBoundSplit
// and absent requested values: a permitted later call stages real mutations.
// Full 25,000-value populations and maximum-key scenarios use bounded public
// calls during measured windows; their original unsplit lists test refusal.
func (d *TopicLockDataset) Build(tb testing.TB, h *ReleaseHarness) {
	tb.Helper()
	d.WithStoppedStore(tb, h, func(ctx context.Context, s *store.Store, dep core.Deployment) {
		d.buildPlan(tb, ctx, s, dep, h)
		owners := TopicReleaseOwners()
		for scenario := TopicLockDelete; scenario < topicLockScenarioCount; scenario++ {
			owner := owners[(int(scenario)+2)%len(owners)]
			if scenario == TopicLockMergeCompletion {
				owner = d.Handles[TopicLockMergeIntoSmall].Owner
			}
			if scenario == TopicLockChurnAnchor {
				owner = owners[TopicLockChangeOwner]
			}
			key := TopicReleaseKey(TopicPerfTopicsPerOwner + int(scenario))
			if scenario == TopicLockMaxKeys {
				key = TopicAliasFullSetOf().Display
			}
			handle := TopicLockHandle{Owner: owner, Key: key}
			d.Handles[scenario] = handle
			if scenario == TopicLockKilledAdd {
				values := TopicAddBytes(TopicLockValuesOf(scenario)[:TopicReadBoundMutationValues]...)
				k, err := topickey.Parse(topickey.ParamKey, key)
				if err != nil {
					tb.Fatal(err)
				}
				seed := SeedTopicReadBoundSplit(tb, s, owner, store.TopicSeedKey{Written: k.Written, Folded: k.Folded}, nil, values...)
				handle.Values = len(seed)
				page, err := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: owner, FoldedKey: k.Folded, AfterPosition: -1, Limit: int64(len(seed) + 1)})
				if err != nil || page.More {
					tb.Fatalf("read-bound release seed: %+v %v", page, err)
				}
				handle.Number = page.TopicNumber
				numbers := make([]int64, len(page.Values))
				for i, v := range page.Values {
					numbers[i], err = s.TestOnlyResolveTopicValueNumber(ctx, owner, page.TopicNumber, v.Position, v.Bytes)
					if err != nil {
						tb.Fatal(err)
					}
				}
				state, err := s.ReadTopicEmbeddingState(ctx)
				if err != nil {
					tb.Fatal(err)
				}
				if _, err = s.TestOnlySeedTopicVectors(ctx, store.TopicVectorSeed{Owner: owner, Model: state.CurrentModel, ValueNumbers: numbers, Vector: func(n int64) []float32 { return TopicStoreVector(int(n)) }}); err != nil {
					tb.Fatal(err)
				}
				d.Handles[scenario] = handle
				continue
			}
			if scenario == TopicLockInlineAdd || scenario == TopicLockStagedAdd || scenario == TopicLockKilledAdd || scenario == TopicLockEndDelete || scenario == topicLockFiller || scenario == TopicLockChurnAnchor {
				continue
			}
			values := TopicLockValuesOf(scenario)
			if scenario == TopicLockMergeCompletion {
				values = TopicLockValuesOf(TopicLockMergeIntoSmall)[:TopicLockMergeOne]
			}
			if scenario == TopicLockMergeIntoSmall || scenario == TopicLockMergeIntoLarge {
				other := TopicReleaseKey(TopicPerfTopicsPerOwner + int(topicLockScenarioCount) + int(scenario))
				small, many := values[:TopicLockMergeOne], values[TopicLockMergeOne:]
				into, from := small, many
				if scenario == TopicLockMergeIntoLarge {
					into, from = many, small
				}
				d.seedLockTopic(tb, ctx, s, owner, key, into, true)
				d.seedLockTopic(tb, ctx, s, owner, other, from, true)
				handle.OtherKey = other
			} else {
				d.seedLockTopic(tb, ctx, s, owner, key, values, true)
			}
			handle.Values = len(values)
			handle.Number = d.lockPage(tb, ctx, s, handle).TopicNumber
			d.Handles[scenario] = handle
		}
		// No preceding deletions/reseeds: vec0 appends in the newest chunk.
		// Fill exactly to its final inline block, using the exported chunk size.
		target := d.Handles[TopicLockEndDelete]
		partitions := TopicVectorPartitions(tb, d.StateDir, target.Owner)
		var valid int64
		for _, p := range partitions {
			if p.Model == h.TEIModelID {
				valid += p.ValidVectors
			}
		}
		filler := (store.TopicChunkSlots - int(valid%store.TopicChunkSlots) - TopicLockEndValues + store.TopicChunkSlots) % store.TopicChunkSlots
		fill := d.Handles[topicLockFiller]
		fill.Owner = target.Owner
		fill.Values = filler
		if filler > 0 {
			d.seedLockTopic(tb, ctx, s, fill.Owner, fill.Key, TopicLockValuesOf(topicLockFiller)[:filler], true)
		}
		d.Handles[topicLockFiller] = fill
		d.seedLockTopic(tb, ctx, s, target.Owner, target.Key, TopicLockValuesOf(TopicLockEndDelete), true)
		target.Values = TopicLockEndValues
		target.Number = d.lockPage(tb, ctx, s, target).TopicNumber
		d.Handles[TopicLockEndDelete] = target
		d.seedChurnAnchors(tb, ctx, s, h.TEIModelID)
	})
	d.InitialVectors = TopicVectorCount(tb, d.StateDir, h.TEIModelID)
	want := int64(TopicPerfTotalValues)
	stored := map[string]int64{}
	for _, h := range d.Handles {
		want += int64(h.Values)
		stored[h.Owner] += int64(h.Values)
	}
	d.BackgroundReadCeiling = 2 * TopicPerfValuesPerOwner
	for _, n := range stored {
		d.BackgroundReadCeiling = max(d.BackgroundReadCeiling, TopicPerfValuesPerOwner+n)
	}
	if d.InitialVectors != want {
		tb.Fatalf("Topic lock initial vectors=%d want=%d", d.InitialVectors, want)
	}
	d.AssertNoBacklog(tb)
}

// Stable live anchors share the key-change owner's partition but are not key
// changed. One per initial current-vector chunk prevents whole-empty-chunk
// deletion from hiding the required compaction work during the four rounds.
// The 100x250 base workload and every replaced-vector count stay unchanged.
// All setup replacements use the existing capped point-delete/insert seed form.
func (d *TopicLockDataset) seedChurnAnchors(tb testing.TB, ctx context.Context, s *store.Store, model string) {
	tb.Helper()
	h := d.Handles[TopicLockChurnAnchor]
	h.Values = TopicLockAnchorValues
	anchors := d.seedLockTopic(tb, ctx, s, h.Owner, h.Key, TopicLockValuesOf(TopicLockChurnAnchor)[:h.Values], false)
	numbers := d.baseNumbers(tb, ctx, s, d.Plan.Owners[TopicLockChangeOwner])
	offset := TopicLockValues % store.TopicChunkSlots
	used := 0
	for len(numbers) > 0 {
		if used >= len(anchors) {
			tb.Fatal("Topic lock anchor projection too small")
		}
		if _, err := s.TestOnlySeedTopicVectors(ctx, store.TopicVectorSeed{Owner: h.Owner, Model: model, ValueNumbers: anchors[used : used+1], Vector: func(n int64) []float32 { return TopicStoreVector(int(n)) }}); err != nil {
			tb.Fatal(err)
		}
		used++
		n := min(store.TopicChunkSlots-offset-1, len(numbers))
		if n > 0 {
			if _, err := s.TestOnlyReseedTopicVectors(ctx, store.TopicVectorSeed{Owner: h.Owner, Model: model, ValueNumbers: numbers[:n], Vector: func(n int64) []float32 { return TopicStoreVector(int(n)) }}); err != nil {
				tb.Fatal(err)
			}
		}
		numbers = numbers[n:]
		offset = 0
	}
	if used < len(anchors) {
		if _, err := s.TestOnlySeedTopicVectors(ctx, store.TopicVectorSeed{Owner: h.Owner, Model: model, ValueNumbers: anchors[used:], Vector: func(n int64) []float32 { return TopicStoreVector(int(n)) }}); err != nil {
			tb.Fatal(err)
		}
	}
	h.Number = d.lockPage(tb, ctx, s, h).TopicNumber
	d.Handles[TopicLockChurnAnchor] = h
	chunks := map[int64]bool{}
	for _, slot := range TopicVectorSlots(tb, d.StateDir, h.Owner, h.Number, model) {
		chunks[slot.ChunkID] = true
	}
	if len(chunks) < TopicLockAnchorChunks {
		tb.Fatalf("Topic lock churn anchors span=%d chunks want at least=%d", len(chunks), TopicLockAnchorChunks)
	}
}

// HoldCleanup arms the existing pause seam by removing only this dataset's
// exact gate file. ReleaseTopicCleanupHold releases the same gate again.
func (d *TopicLockDataset) HoldCleanup(tb testing.TB) {
	tb.Helper()
	if err := os.Remove(d.CleanupGate); err != nil {
		tb.Fatalf("Topic lock cleanup hold: %v", err)
	}
}

// PauseFile names the killed CLI's absent publish gate inside the dataset's
// exact owned directory, so interrupt cleanup covers this fixture as well.
func (d *TopicLockDataset) PauseFile() string {
	return filepath.Join(d.ownedDir, "cli-publish-released")
}

func (d *TopicLockDataset) seedLockTopic(tb testing.TB, ctx context.Context, s *store.Store, owner, key string, values []string, record bool) []int64 {
	tb.Helper()
	k, err := topickey.Parse("key", key)
	if err != nil {
		tb.Fatal(err)
	}
	seed := store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{{Written: k.Written, Folded: k.Folded}}}
	for _, v := range values {
		seed.Values = append(seed.Values, store.TopicSeedValue{Bytes: []byte(v)})
	}
	r, err := s.TestOnlySeedTopicValues(ctx, seed)
	if err != nil {
		tb.Fatal(err)
	}
	if record {
		state, err := s.ReadTopicEmbeddingState(ctx)
		if err != nil {
			tb.Fatal(err)
		}
		if _, err := s.TestOnlySeedTopicVectors(ctx, store.TopicVectorSeed{Owner: owner, Model: state.CurrentModel, ValueNumbers: r.ValueNumbers, Vector: func(n int64) []float32 { return TopicStoreVector(int(n)) }}); err != nil {
			tb.Fatal(err)
		}
	}
	return r.ValueNumbers
}

func (d *TopicLockDataset) lockPage(tb testing.TB, ctx context.Context, s *store.Store, h TopicLockHandle) store.TopicGetPage {
	tb.Helper()
	k, err := topickey.Parse("key", h.Key)
	if err != nil {
		tb.Fatal(err)
	}
	p, err := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: h.Owner, FoldedKey: k.Folded, AfterPosition: -1, Limit: TopicPerfValuesPerTopic})
	if err != nil {
		tb.Fatal(err)
	}
	return p
}

// Snapshot reads complete Topic counts with bounded pages; each value lookup
// and every alias remains within the production store's readonly API.
func (d *TopicLockDataset) Snapshot(tb testing.TB, h TopicLockHandle) (int, int, int64) {
	tb.Helper()
	s, err := store.OpenReadOnly(d.StateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	k, err := topickey.Parse("key", h.Key)
	if err != nil {
		tb.Fatal(err)
	}
	q := store.TopicGetQuery{Owner: h.Owner, FoldedKey: k.Folded, AfterPosition: -1, Limit: TopicPerfValuesPerTopic}
	count, keys := 0, 0
	var number int64
	for {
		p, err := s.ReadTopicGet(d.Context, q)
		if err != nil {
			tb.Fatal(err)
		}
		if !p.Found {
			return 0, 0, 0
		}
		count += len(p.Values)
		keys = len(p.Aliases) + 1
		number = p.TopicNumber
		if !p.More {
			break
		}
		q.AfterPosition = p.Values[len(p.Values)-1].Position
	}
	return count, keys, number
}

// AssertNoBacklog is the initial and stopped-seed premise: no live value is
// pending, failed or awaiting current-key embedding; no recorded vector is absent.
func (d *TopicLockDataset) AssertNoBacklog(tb testing.TB) {
	tb.Helper()
	counts := TopicEmbeddingCounts(tb, d.StateDir)
	if counts.Pending != 0 || counts.Failed != 0 || counts.AwaitingReembed != 0 || TopicMissingVectorCount(tb, d.StateDir) != 0 {
		tb.Fatalf("Topic lock seeded backlog: %+v", counts)
	}
}

// RestoreBase removes all foreground fixtures and restores the destructively
// sampled base owner through core, while stopped. The pass starts with exactly
// the original 175,000 live current vectors, with no worker embedding backlog.
func (d *TopicLockDataset) RestoreBase(tb testing.TB, h *ReleaseHarness) {
	tb.Helper()
	d.WithStoppedStore(tb, h, func(ctx context.Context, s *store.Store, dep core.Deployment) {
		for _, handle := range d.Handles {
			for _, key := range []string{handle.Key, handle.OtherKey} {
				if key != "" {
					d.deleteLockTopic(tb, ctx, s, dep, handle.Owner, key)
				}
			}
		}
		owner := d.Plan.Owners[TopicLockRemovalOwner]
		for _, topic := range owner.Topics {
			d.deleteLockTopic(tb, ctx, s, dep, owner.Owner, topic.Key)
			d.buildTopic(tb, ctx, s, dep, h, owner.Owner, topic)
		}
	})
}

func (d *TopicLockDataset) deleteLockTopic(tb testing.TB, ctx context.Context, s *store.Store, dep core.Deployment, owner, key string) {
	tb.Helper()
	_, err := core.TopicDelete(ctx, s, CoreTopicDeleteRequest(core.DeclareCaller(owner), key), core.WithTopicDeployment(dep), core.WithTopicQueryLogging(false))
	if err != nil {
		tb.Fatal(err)
	}
}

func (d *TopicLockDataset) baseNumbers(tb testing.TB, ctx context.Context, s *store.Store, owner TopicPerfOwner) []int64 {
	tb.Helper()
	var nums []int64
	for _, topic := range owner.Topics {
		p := d.lockPage(tb, ctx, s, TopicLockHandle{Owner: owner.Owner, Key: topic.Key})
		if !p.Found || p.More || len(p.Values) != TopicPerfValuesPerTopic {
			tb.Fatalf("Topic lock pass population values=%d more=%t", len(p.Values), p.More)
		}
		for _, v := range p.Values {
			n, err := s.TestOnlyResolveTopicValueNumber(ctx, owner.Owner, p.TopicNumber, v.Position, v.Bytes)
			if err != nil {
				tb.Fatal(err)
			}
			nums = append(nums, n)
		}
	}
	return nums
}

// SeedPass prepares a phase-end, steady-start, or stale pass only after serve
// and message load stopped. It preserves model config and the first normal
// start's real model; only the existing full-record seed form changes state.
// Stale vectors are unrecorded and made non-live through core delete, while
// cleanup remains held until the pass's complete progress has been observed.
func (d *TopicLockDataset) SeedPass(tb testing.TB, h *ReleaseHarness, phaseEnd, stale bool) {
	tb.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	if err := h.Close(); err != nil {
		tb.Fatal(err)
	}
	before, err := os.ReadFile(config.ModelConfigPath(d.StateDir))
	if err != nil {
		tb.Fatal(err)
	}
	s, err := store.Open(d.StateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	rec := RecordTopicTx(tb, s)
	defer func() { d.records = append(d.records, rec.Records()...) }()
	state, err := s.ReadTopicEmbeddingState(d.Context)
	if err != nil {
		tb.Fatal(err)
	}
	if state.CurrentModel != h.TEIModelID {
		tb.Fatal("Topic lock pass lost real model provenance")
	}
	dep, err := core.ResolveTopicDeploymentStateDir(d.Context, d.StateDir)
	if err != nil {
		tb.Fatal(err)
	}
	dep.AdminSecret = config.ClassifyAdminSecret(h.Secrets.AdminSecret.Reveal())
	state.Phase = store.TopicPhaseSteady
	state.ModelList = nil
	state.DeletionPassProgress = nil
	state.StalePassProgress = nil
	state.StaleVectorModel = ""
	if phaseEnd {
		state.Phase = store.TopicPhaseReembed
		state.PhaseNumber++
		start := state.PhaseNumber
		state.UpgradeStartNumber = &start
	}
	if stale {
		state.StaleVectorModel = state.CurrentModel
	} else {
		state.ModelList = []string{UpgradeFakeModelIDAlpha}
	}
	if _, err := s.TestOnlySeedTopicEmbeddingState(d.Context, state); err != nil {
		tb.Fatal(err)
	}
	var current int
	for oi, owner := range d.Plan.Owners {
		nums := d.baseNumbers(tb, d.Context, s, owner)
		current += len(nums)
		model := UpgradeFakeModelIDAlpha
		if stale {
			model = state.CurrentModel
			nums = nil
			for ti, topic := range owner.Topics {
				key := TopicReleaseKey(2*TopicPerfTopicsPerOwner + ti)
				n := d.seedLockTopic(tb, d.Context, s, owner.Owner, key, topic.Values(), false)
				nums = append(nums, n...)
				d.deleteLockTopic(tb, d.Context, s, dep, owner.Owner, key)
			}
			d.StaleValues += int64(len(nums))
		}
		if _, err := s.TestOnlySeedUnrecordedTopicVectors(d.Context, store.TopicVectorSeed{Owner: owner.Owner, Model: model, ValueNumbers: nums, Vector: func(n int64) []float32 { return TopicStoreVector(int(n) + oi) }}); err != nil {
			tb.Fatal(err)
		}
	}
	if current != TopicPerfTotalValues {
		tb.Fatalf("Topic lock pass current population=%d want=%d", current, TopicPerfTotalValues)
	}
	after, err := os.ReadFile(config.ModelConfigPath(d.StateDir))
	if err != nil || !bytes.Equal(before, after) {
		tb.Fatalf("Topic lock pass changed model configuration: %v", err)
	}
	d.PassStartVectors = 0
	for _, partition := range TopicVectorPartitions(tb, d.StateDir, "") {
		d.PassStartVectors += partition.ValidVectors
	}
	if d.PassStartVectors < 2*TopicPerfTotalValues {
		tb.Fatalf("Topic lock pass vectors=%d below full current+extra workload", d.PassStartVectors)
	}
	currentVectors := TopicVectorCount(tb, d.StateDir, state.CurrentModel)
	if stale {
		if currentVectors != 2*TopicPerfTotalValues {
			tb.Fatalf("Topic lock stale current-model vectors=%d", currentVectors)
		}
	} else if currentVectors != TopicPerfTotalValues || TopicVectorCount(tb, d.StateDir, UpgradeFakeModelIDAlpha) != TopicPerfTotalValues {
		tb.Fatalf("Topic lock deletion pass current/replaced partition populations differ from full workload: current=%d", currentVectors)
	}
	d.AssertNoBacklog(tb)
	if phaseEnd {
		counts := TopicEmbeddingCounts(tb, d.StateDir)
		if counts.ReembedPhase == nil || counts.ReembedPhase.ReEmbedded != TopicPerfTotalValues || counts.ReembedPhase.Awaiting != 0 {
			tb.Fatalf("Topic lock phase-end backlog premise: %+v", counts.ReembedPhase)
		}
	}
}

// Records returns every complete stopped-seeding/restore record plus the joined
// serve/CLI file. Call it only after all measured work and processes have ended.
func (d *TopicLockDataset) Records() ([]store.TopicTxStats, error) {
	recs, err := ReadTopicTxLog(d.TxPath)
	return SortTopicTxByBegin(append(recs, d.records...)), err
}

// GateRecords reads each complete joined serve's gate file independently, since
// admission sequences reset at restart. No live file is read by this method.
func (d *TopicLockDataset) GateRecords() ([]GateRecord, error) {
	var out []GateRecord
	var errs []error
	for _, path := range d.gatePaths {
		rec, err := ReadGateLogFile(path)
		errs = append(errs, err)
		out = append(out, rec)
	}
	return out, errors.Join(errs...)
}

// TopicLockEmbeddingInputs counts actual Topic-side embed admissions overlapping
// a measured window, including straddlers. Zero worker commits alone cannot
// prove that an embed call was never sent and then discarded by its write guard.
func TopicLockEmbeddingInputs(records []GateRecord, start, end time.Time) int {
	n := 0
	for _, rec := range records {
		for _, batch := range rec.Batches {
			if batch.Side == embedgate.SideTopic && batch.Reached.Before(end) && !batch.Completed.Before(start) {
				n += batch.Inputs
			}
		}
	}
	return n
}

// TopicLockRoundAlias gives every Topic one distinct alias per key-change round.
func TopicLockRoundAlias(topic, round int) string {
	return fmt.Sprintf("Example lock round %d reference %03d", round, topic)
}

// TopicLockAliasRefusal is the exact count-limit refusal for the original bulk
// alias list to the maximum-key fixture; submitted keys are distinct from its keys.
func TopicLockAliasRefusal() string {
	return core.TopicAliasesOverItemLimitError(TopicLockAliasCount).Error()
}

// TopicLockFinalState is the joined run's complete numeric/model bookkeeping
// and chunk premise. All component reads run even when an earlier one fails.
type TopicLockFinalState struct {
	Embedding                  store.TopicEmbeddingState
	Counts                     store.TopicAdminStatus
	Stages                     int
	Lease, RowWork, VectorWork bool
	Partitions                 []store.TopicVectorPartitionState
	MissingVectors             int64
}

// FinalState returns every quiescence assertion as one joined error without
// Fatal, allowing the acceptance test to evaluate/log all other final checks.
func (d *TopicLockDataset) FinalState(ctx context.Context) (TopicLockFinalState, error) {
	var out TopicLockFinalState
	var errs []error
	var err error
	out.Embedding, err = store.ReadTopicEmbeddingStateFromDir(ctx, d.StateDir)
	errs = append(errs, err)
	if out.Embedding.Phase != store.TopicPhaseSteady || len(out.Embedding.ModelList) != 0 || out.Embedding.StaleVectorModel != "" || out.Embedding.DeletionPassProgress != nil || out.Embedding.StalePassProgress != nil {
		errs = append(errs, errors.New("Topic lock final phase/pass state not quiescent"))
	}
	stages, err := store.ReadTopicStages(ctx, d.StateDir)
	errs = append(errs, err)
	out.Stages = len(stages)
	out.Lease, err = store.AnyTopicLeaseUnexpired(ctx, d.StateDir, time.Now(), store.TopicLeasePeriod)
	errs = append(errs, err)
	space, err := store.TestOnlyTopicVectorSpaceFromDir(ctx, d.StateDir, "")
	errs = append(errs, err)
	out.VectorWork = space.Outstanding
	out.Partitions = space.Partitions
	out.MissingVectors, err = store.TestOnlyTopicMissingVectorCountFromDir(ctx, d.StateDir)
	errs = append(errs, err)
	s, err := store.OpenReadOnly(d.StateDir)
	errs = append(errs, err)
	if err == nil {
		out.Counts, err = s.ReadTopicAdminStatus(ctx)
		errs = append(errs, err)
		_, out.RowWork, err = s.FindTopicCleanup(ctx)
		errs = append(errs, err)
		for _, kind := range []coretype.PendingKind{coretype.PendingEmbed, coretype.PendingChunk} {
			n, err := s.CountPending(ctx, kind)
			errs = append(errs, err)
			if n.Pending != 0 || n.InProgress != 0 || n.Failed != 0 {
				errs = append(errs, fmt.Errorf("Topic lock final message work %s not drained", kind))
			}
		}
		errs = append(errs, s.Close())
	}
	if out.Stages != 0 || out.Lease || out.RowWork || out.VectorWork || out.MissingVectors != 0 || out.Counts.Pending != 0 || out.Counts.Failed != 0 || out.Counts.AwaitingReembed != 0 {
		errs = append(errs, errors.New("Topic lock final work/lease/stage/vector state not quiescent"))
	}
	return out, errors.Join(errs...)
}

func init() { AllTopicFixtureLiterals = append(AllTopicFixtureLiterals, "Example lock round") }

// TopicPerfWriteSnapshot is independent evidence for mutation samples. It is
// collected before/after the timed RPC; state-only results prove no work.
type TopicPerfWriteSnapshot struct {
	Usage store.TopicUsage
	Pages []store.TopicGetPage
}

func ReadTopicPerfWriteSnapshot(ctx context.Context, stateDir, owner string, req TopicRequest) (TopicPerfWriteSnapshot, error) {
	var snap TopicPerfWriteSnapshot
	var err error
	snap.Usage, err = store.ReadTopicUsage(ctx, stateDir, owner)
	if err != nil {
		return snap, err
	}
	keys := []*string{req.Key}
	if req.Op == TopicOpMerge {
		keys = []*string{req.IntoKey, req.FromKey}
	}
	for _, name := range keys {
		if name == nil {
			return snap, fmt.Errorf("mutation lacks key")
		}
		key, e := topickey.Parse("key", *name)
		if e != nil {
			return snap, e
		}
		p, e := store.ReadTopicGetStateDir(ctx, stateDir, store.TopicGetQuery{Owner: owner, FoldedKey: key.Folded, AfterPosition: -1, Limit: 2*TopicPerfValuesPerTopic + 1})
		if e != nil {
			return snap, e
		}
		if p.More {
			return snap, fmt.Errorf("mutation snapshot incomplete")
		}
		snap.Pages = append(snap.Pages, p)
	}
	return snap, nil
}
func CheckTopicPerfMutation(req TopicRequest, before, after TopicPerfWriteSnapshot) error {
	fail := func() error {
		return fmt.Errorf("Topic perf %s premise/effect mismatch (no-op samples are invalid)", req.Op)
	}
	if len(before.Pages) == 0 || len(before.Pages) != len(after.Pages) || reflect.DeepEqual(before, after) {
		return fail()
	}
	b, a := before.Pages[0], after.Pages[0]
	wantUsage := before.Usage
	keys := func(p store.TopicGetPage) []string {
		if !p.Found {
			return nil
		}
		return append([]string{p.DisplayKey}, p.Aliases...)
	}
	vals := func(p store.TopicGetPage) []string {
		var out []string
		for _, v := range p.Values {
			out = append(out, string(v.Bytes))
		}
		return out
	}
	bv, av := vals(b), vals(a)
	if !b.Found {
		return fail()
	}
	switch req.Op {
	case TopicOpAdd, TopicOpRemove:
		if len(req.Values) != 1 || !a.Found || !slices.Equal(keys(b), keys(a)) {
			return fail()
		}
		value := req.Values[0]
		present := slices.Contains(bv, value)
		if req.Op == TopicOpAdd {
			if present {
				return fail()
			}
			wantUsage.ValuesUsed++
			wantUsage.BytesUsed += int64(len(value))
			if !slices.Equal(av, append(bv, value)) {
				return fail()
			}
		} else {
			if !present {
				return fail()
			}
			wantUsage.ValuesUsed--
			wantUsage.BytesUsed -= int64(len(value))
			wanted := slices.DeleteFunc(slices.Clone(bv), func(v string) bool { return v == value })
			if !slices.Equal(av, wanted) {
				return fail()
			}
		}
	case TopicOpAliasAdd, TopicOpAliasRemove:
		if len(req.Aliases) != 1 || !a.Found || !slices.Equal(bv, av) {
			return fail()
		}
		alias := req.Aliases[0]
		if req.Op == TopicOpAliasAdd {
			if slices.Contains(keys(b), alias) {
				return fail()
			}
			wantUsage.BytesUsed += int64(len(alias))
			if !slices.Equal(keys(a), append(keys(b), alias)) {
				return fail()
			}
		} else {
			if !slices.Contains(keys(b), alias) {
				return fail()
			}
			wantUsage.BytesUsed -= int64(len(alias))
			wanted := slices.DeleteFunc(keys(b), func(k string) bool { return k == alias })
			if !slices.Equal(keys(a), wanted) {
				return fail()
			}
		}
	case TopicOpDelete:
		if len(bv) != TopicPerfValuesPerTopic || a.Found {
			return fail()
		}
		wantUsage.TopicsUsed--
		wantUsage.ValuesUsed -= int64(len(bv))
		for _, k := range keys(b) {
			wantUsage.BytesUsed -= int64(len(k))
		}
		for _, v := range bv {
			wantUsage.BytesUsed -= int64(len(v))
		}
	case TopicOpMerge:
		if len(before.Pages) != 2 {
			return fail()
		}
		source := before.Pages[1]
		sv := vals(source)
		if !source.Found || source.DisplayKey == b.DisplayKey || len(bv) != TopicPerfValuesPerTopic || len(sv) != TopicPerfValuesPerTopic {
			return fail()
		}
		for _, v := range sv {
			if slices.Contains(bv, v) {
				return fail()
			}
		}
		if !slices.Equal(av, append(bv, sv...)) || !slices.Equal(keys(a), append(keys(b), keys(source)...)) || !reflect.DeepEqual(after.Pages[0], after.Pages[1]) {
			return fail()
		}
		wantUsage.TopicsUsed--
	default:
		return fail()
	}
	if after.Usage != wantUsage {
		return fail()
	}
	return nil
}
