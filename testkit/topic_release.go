//go:build release

package testkit

// Release-only Topic populations and observations shared by freshness,
// upgrade and ranking acceptance. Every state directory belongs to the test.

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topickey"
)

const (
	TopicReleaseOwnerCount        = 7
	TopicReleaseBacklogSize       = 1000
	TopicReleaseMessageBackfill   = 50000
	TopicReleaseValueBytes        = 1024
	TopicReleaseKeyBytes          = 768
	TopicReleaseFreshnessIdle     = 60 * time.Second
	TopicReleaseFreshnessBackfill = 120 * time.Second
	TopicReleaseRankingCount      = 250
	topicReleasePoll              = 25 * time.Millisecond
	topicReleaseSeedTimeout       = 15 * time.Minute
	topicReleaseCallerEnv         = "RECALL_TEST_TOPIC_RELEASE_CALLER"
	TopicReleaseDisplayKey        = "Example astronomy observatory and telescope research"
	TopicReleaseControlKey        = "Example bakery recipes and bread preparation"
)

// TopicReleaseOwners returns seven well-formed identities in the JSONL
// instance. Topic acceptance does not depend on message memberships.
func TopicReleaseOwners() []string {
	owners := make([]string, TopicReleaseOwnerCount)
	for i := range owners {
		owners[i] = JSONLPosterID(fmt.Sprintf("U0EXAMPLE%02d", i+1))
	}
	return owners
}

// TopicReleaseValue is distinct English text within the freshness size.
func TopicReleaseValue(n int) string {
	prefix := fmt.Sprintf("Example note number %06d. The team recorded observations, reviewed the evidence and prepared a clear report for the next meeting.", n)
	const sentence = " The team reviewed clear notes."
	return prefix + strings.Repeat(sentence, (TopicReleaseValueBytes-len(prefix))/len(sentence))
}

// TopicReleaseKey keeps each freshness Topic's complete key document small.
func TopicReleaseKey(n int) string { return fmt.Sprintf("Example research notes %02d", n) }

// TopicReleaseBacklog is grouped by owner to avoid one call per value.
// Each owner-grouped request fits both public call bounds. count includes
// only the complete backlog population; a caller adding a measured value
// leaves room for it within TopicReleaseBacklogSize.
func TopicReleaseBacklog(count int) []TopicRequest {
	if count < 0 || count > TopicReleaseBacklogSize {
		panic("Topic release backlog exceeds the freshness population")
	}
	owners := TopicReleaseOwners()
	requests := make([]TopicRequest, len(owners))
	for i, owner := range owners {
		requests[i] = TopicRequest{Op: TopicOpAdd, Owner: TopicOwnerArg(owner), Key: TopicKeyArg(TopicReleaseKey(i))}
	}
	for i := 0; i < count; i++ {
		j := i % len(owners)
		requests[j].Values = append(requests[j].Values, TopicReleaseValue(i))
	}
	return requests
}

// TopicReleaseDeployment supplies all four fixtures and a generated secret.
// The disabled JSONL instance declares the connector deployment without
// creating message work during the no-message freshness run.
func TopicReleaseDeployment(tb testing.TB) (ReleaseHarnessOptions, SurfaceCaller) {
	tb.Helper()
	connectors := ConnectorsSingleDisabled(filepath.Join(tb.TempDir(), "source.jsonl"))
	visibility := VisibilityEnforced()
	topics := TopicsConfigWith(topicsSpecOf(TopicsConfigDefaults().With(TopicsConfigKeyMaxKeyBytes, TopicReleaseKeyBytes)))
	secret := NewAdminSecret(tb)
	return ReleaseHarnessOptions{Connectors: &connectors, Visibility: &visibility, TopicsConfig: &topics, Secrets: &SecretsFixture{AdminSecret: secret}, BeforeStart: SeedTopicReleaseOwners}, CallerEnv(topicReleaseCallerEnv, secret.Reveal())
}

// SeedTopicReleaseOwners supplies the accepted bot records through the
// exported poster-report surface; no message or membership work is queued.
func SeedTopicReleaseOwners(tb testing.TB, stateDir string) {
	tb.Helper()
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	bot, gone := true, false
	for i, owner := range TopicReleaseOwners() {
		if err := s.ApplyPosterReport(context.Background(), owner, fmt.Sprintf("Example research bot %d", i+1), &bot, &gone, ContractEpoch); err != nil {
			tb.Fatal(err)
		}
	}
}

// SeedTopicReleaseMessageBackfill queues the required real message items
// through exported store operations, before resident workers can claim them.
func SeedTopicReleaseMessageBackfill(tb testing.TB, stateDir string) {
	tb.Helper()
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), topicReleaseSeedTimeout)
	defer cancel()
	for i := 0; i < TopicReleaseMessageBackfill; i++ {
		external := fmt.Sprintf("topic-release-message-%06d", i)
		payload, err := json.Marshal(struct {
			Source     string `json:"source"`
			ExternalID string `json:"external_id"`
		}{UpgradeCorpusSource, external})
		if err != nil {
			tb.Fatal(err)
		}
		_, err = s.InsertItem(ctx, coretype.Item{Source: UpgradeCorpusSource, ExternalID: external, Scope: JSONLConversationRef(JSONLChannelOne), Timestamp: ContractEpoch.Add(time.Duration(i) * time.Second), Author: JSONLBotOne, Text: TopicReleaseValue(i)}, store.PendingWork{Kind: coretype.PendingEmbed, PayloadJSON: string(payload)})
		if err != nil {
			tb.Fatalf("seed pending message %d: %v", i, err)
		}
	}
	counts, err := s.CountPending(ctx, coretype.PendingEmbed)
	if err != nil || counts.Pending < TopicReleaseMessageBackfill {
		tb.Fatalf("backfill not queued: %+v, %v", counts, err)
	}
}

// TopicReleaseRankingFixture keeps display-key and later alias experiments
// on one population. Values omit the distinctive display-key terms.
type TopicReleaseRankingFixture struct {
	Key, ControlKey, Query string
	Values, Controls       []string
}

// TopicReleaseKeyRanking deliberately keeps every key/query word out of the
// values. The control has ordinary report text too; it is not made easier by
// injecting the query into targets or using anomalous control embeddings.
type TopicReleaseKeyRanking struct {
	Into, From, Alias, FromAlias, Control string
	IntoValues, FromValues, Controls      []string
}

const TopicReleaseAwaitingCount = 20000

// TopicReleaseRankingOwner leaves the upgrade's original seven-owner workload
// and all of its capacity intact when EA-13 adds a separate ranking population.
func TopicReleaseRankingOwner() string { return TopicOwnerIdentityOf(TopicReleaseAwaitingCount) }

// CheckTopicReleaseRanking requires every target, exactly once, before the
// first control. Diagnostics preserve the offending rank and scores without
// printing a page of long value text.
func CheckTopicReleaseRanking(result *core.TopicSearchResult, key string, targets []string) error {
	if result == nil || result.NotYetSearchable == nil || *result.NotYetSearchable != 0 {
		return fmt.Errorf("ranking not settled: %+v", result)
	}
	want := make(map[string]bool, len(targets))
	for _, value := range targets {
		want[value] = true
	}
	if len(result.Results) < len(targets) {
		return fmt.Errorf("ranking has %d hits for %d targets", len(result.Results), len(targets))
	}
	for rank, row := range result.Results[:len(targets)] {
		if row.DisplayKey != key || !want[row.Value] {
			var scores []string
			for i, hit := range result.Results {
				scores = append(scores, fmt.Sprintf("rank=%d key=%q score=%.17g", i, hit.DisplayKey, hit.Score))
			}
			return fmt.Errorf("first incorrect rank=%d key=%q score=%.17g; remaining targets=%d; scores: %s", rank, row.DisplayKey, row.Score, len(want), strings.Join(scores, "; "))
		}
		delete(want, row.Value)
	}
	if len(want) != 0 {
		return fmt.Errorf("ranking omitted %d targets", len(want))
	}
	return nil
}

func TopicReleaseAliasRanking() TopicReleaseKeyRanking {
	f := TopicReleaseKeyRanking{
		Into:      "Observatory telescope research",
		From:      "Planetary orbit measurements",
		Alias:     "Celestial astronomy instruments",
		Control:   "Bakery recipes bread preparation",
		FromAlias: "Stellar navigation charts",
	}
	for i := 0; i < TopicReleaseRankingCount; i++ {
		f.IntoValues = append(f.IntoValues, TopicReleaseValue(i))
		f.FromValues = append(f.FromValues, TopicReleaseValue(i+TopicReleaseRankingCount))
		f.Controls = append(f.Controls, TopicReleaseValue(i+2*TopicReleaseRankingCount))
	}
	return f
}

func TopicReleaseAwaitingAlias(n int) string {
	return fmt.Sprintf("Example collected evidence %02d", n)
}

// RestartTopicReleaseServe retains the initial real harness's owned state and
// resolved model; initial seeding never runs again on a measurement restart.
func RestartTopicReleaseServe(tb testing.TB, initial *ReleaseHarness, opts ReleaseHarnessOptions) (*ReleaseHarness, error) {
	tb.Helper()
	if err := initial.Close(); err != nil {
		return nil, err
	}
	opts.BeforeStart = nil
	opts.StateDir = initial.StateDir
	if opts.Secrets != nil && initial.Secrets != nil {
		secret := *opts.Secrets
		secret.ConfigHome = initial.Secrets.ConfigHome
		opts.Secrets = &secret
	}
	h, err := startReleaseServe(tb, opts, initial.StateDir)
	if err == nil && h.TEIModelID != initial.TEIModelID {
		tb.Fatalf("release backend changed model between starts: %s -> %s", initial.TEIModelID, h.TEIModelID)
	}
	return h, err
}

func init() {
	f := TopicReleaseAliasRanking()
	AllTopicFixtureLiterals = append(AllTopicFixtureLiterals, f.Into, f.From, f.Alias, f.FromAlias, f.Control, TopicReleaseDisplayKey, TopicReleaseControlKey)
	for i := 0; i < TopicReleaseOwnerCount; i++ {
		AllTopicFixtureLiterals = append(AllTopicFixtureLiterals, TopicReleaseKey(i), TopicReleaseAwaitingAlias(i))
	}
}

// SeedTopicReleaseAwaiting runs only after a real first start has recorded
// the harness-resolved model and has stopped. Core adds create the population;
// only the vectors use the store's existing test seeding entry point. A real
// alias add then makes every seeded vector stale at its original key version.
func SeedTopicReleaseAwaiting(tb testing.TB, h *ReleaseHarness, admin SurfaceCaller) {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), topicReleaseSeedTimeout)
	defer cancel()
	var seeds []TopicAwaitingSeed
	next := 0
	for i, owner := range TopicReleaseOwners() {
		n := TopicReleaseAwaitingCount / TopicReleaseOwnerCount
		if i < TopicReleaseAwaitingCount%TopicReleaseOwnerCount {
			n++
		}
		seed := TopicAwaitingSeed{Owner: owner, Key: TopicReleaseKey(i), Alias: TopicReleaseAwaitingAlias(i)}
		for j := 0; j < n; j++ {
			seed.Values = append(seed.Values, TopicReleaseValue(next))
			next++
		}
		seeds = append(seeds, seed)
	}
	if err := SeedTopicAwaiting(tb, ctx, h.ServeHarness, admin, h.TEIModelID, seeds); err != nil {
		tb.Fatal(err)
	}
	counts := TopicEmbeddingCounts(tb, h.StateDir)
	if counts.AwaitingReembed != TopicReleaseAwaitingCount || counts.Pending != 0 || counts.Failed != 0 {
		tb.Fatalf("awaiting seed must be complete before restart: %+v", counts)
	}
}

// TopicKeyChangeFreshness includes the status and ranking round trips in the
// target. A ranking failure after awaiting reaches zero is final: callers must
// preserve scores/positions and escalate instead of tuning the fixture.
func TopicKeyChangeFreshness(tb testing.TB, h *ServeHarness, admin SurfaceCaller, returned time.Time, bound time.Duration, ranking func(context.Context) error) time.Duration {
	tb.Helper()
	ctx, cancel := context.WithDeadline(context.Background(), returned.Add(bound))
	defer cancel()
	var last any
	for {
		st, err := RunMCPStatusCaller(ctx, h, admin)
		if err != nil {
			tb.Fatalf("key-change status: %v (last %+v)", err, last)
		}
		if st.Topics == nil || st.Topics.Admin == nil {
			tb.Fatal("key-change status missing admin Topic counts")
		}
		last = st.Topics.Admin
		if st.Topics.Admin.AwaitingReembed == 0 {
			if err := ranking(ctx); err != nil {
				tb.Fatalf("key-change ranking failed; preserve fixture and escalate: %v", err)
			}
			elapsed := time.Since(returned)
			if elapsed > bound {
				tb.Fatalf("key-change freshness %s exceeds %s", elapsed, bound)
			}
			return elapsed
		}
		select {
		case <-ctx.Done():
			tb.Fatalf("key change not fresh within %s: %+v", bound, last)
		case <-time.After(topicReleasePoll):
		}
	}
}

func TopicReleaseDisplayRanking() TopicReleaseRankingFixture {
	f := TopicReleaseRankingFixture{Key: TopicReleaseDisplayKey, ControlKey: TopicReleaseControlKey, Query: TopicReleaseDisplayKey}
	for i := 0; i < TopicReleaseRankingCount; i++ {
		f.Values = append(f.Values, TopicReleaseValue(i))
		f.Controls = append(f.Controls, TopicReleaseValue(i+TopicReleaseRankingCount))
	}
	return f
}

// TopicTimeToSearchable polls the measured owner's own Topic on both
// surfaces. Elapsed time begins when the measured add returned, not when
// this helper starts, and includes the successful search's round trip.
func TopicTimeToSearchable(tb testing.TB, h *ServeHarness, owner, key, value string, added time.Time, bound time.Duration) time.Duration {
	tb.Helper()
	ctx, cancel := context.WithDeadline(context.Background(), added.Add(bound))
	defer cancel()
	var last string
	req := TopicRequest{Op: TopicOpSearch, Key: TopicKeyArg(key), Text: TopicTextArg(value), Mode: TopicModeArg(core.TopicSearchModeSemantic), K: TopicKArg(core.MaxK), MaxTotal: TopicMaxTotalArg(core.MaxK)}
	caller := CallerLiteral(owner)
	for {
		// During drain two reads legitimately see different counts and
		// rankings. Observe one surface until this Topic settles, then
		// compare the full stable page through the shared parity runner.
		r, err := RunMCPTopic(ctx, h, req, caller)
		if err != nil {
			tb.Fatalf("freshness search: %v (last %s)", err, last)
		}
		if r.Search != nil && r.Search.NotYetSearchable != nil && *r.Search.NotYetSearchable == 0 {
			for _, hit := range r.Search.Results {
				if hit.Value == value {
					pair, err := RunTopic(ctx, h, req, caller)
					if err != nil {
						tb.Fatal(err)
					}
					if err := CheckTopicEquivalence(pair); err != nil {
						tb.Fatal(err)
					}
					settled := pair[StatusSurfaceCLI].Search
					found := false
					if settled != nil && settled.NotYetSearchable != nil && *settled.NotYetSearchable == 0 {
						for _, row := range settled.Results {
							found = found || row.Value == value
						}
					}
					if !found {
						tb.Fatalf("searchable value disappeared on settled parity read: %+v", settled)
					}
					return time.Since(added)
				}
			}
		}
		last = fmt.Sprintf("rejected=%v search=%+v", r.Rejected(), r.Search)
		select {
		case <-ctx.Done():
			tb.Fatalf("value not searchable within %s: %s", bound, last)
		case <-time.After(topicReleasePoll):
		}
	}
}

// This larger phase population keeps Topic backlog observable through the
// measured foreground window; it is independent of the new-value benchmark.
const TopicReleaseUpgradeBacklog = TopicReleaseOwnerCount * (int(TopicsConfigDefaultMaxValues) - 3)
const TopicReleaseUpgradeWait = 30 * time.Minute

// TopicReleasePhaseDrainWait is the test-only budget for reaching SR-11.5's
// phase-completion condition; SR-11.5 specifies no drain-time target.
const TopicReleasePhaseDrainWait = 105 * time.Minute

const TopicReleaseWindowPoll = 25 * time.Millisecond

// SeedTopicReleaseUpgradeCorpus writes actual English messages and fake-model
// vectors before serve starts. There is no synthetic pending queue: the real
// startup upgrade derives its message backlog from these durable rows.
func SeedTopicReleaseUpgradeCorpus(tb testing.TB, dir string) {
	tb.Helper()
	ct, err := NewFakeConceptTable()
	if err != nil {
		tb.Fatal(err)
	}
	emb, err := NewUpgradeFakeEmbedder(UpgradeFakeModelIDAlpha, ct)
	if err != nil {
		tb.Fatal(err)
	}
	s, err := store.Open(dir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), topicReleaseSeedTimeout)
	defer cancel()
	if err := s.SetActiveModelID(ctx, UpgradeFakeModelIDAlpha); err != nil {
		tb.Fatal(err)
	}
	for i := 0; i < TopicReleaseMessageBackfill; i++ {
		text := TopicReleaseValue(i)
		item, err := s.InsertItem(ctx, coretype.Item{Source: UpgradeCorpusSource, ExternalID: fmt.Sprintf("topic-release-upgrade-%06d", i), Scope: JSONLConversationRef(JSONLChannelOne), Timestamp: ContractEpoch.Add(time.Duration(i) * time.Second), Author: JSONLBotOne, Text: text})
		if err != nil {
			tb.Fatal(err)
		}
		vector, err := emb.EmbedOne(ctx, text)
		if err != nil {
			tb.Fatal(err)
		}
		if skipped, err := s.WriteEmbedding(ctx, store.Embedding{ID: item.ID, Kind: store.EmbeddingKindItem, Source: UpgradeCorpusSource, Scope: item.Scope, ModelID: UpgradeFakeModelIDAlpha, Text: text, Vector: vector}); err != nil || skipped {
			tb.Fatalf("seed message embedding skipped=%t err=%v", skipped, err)
		}
	}
}

// SeedTopicReleaseUpgradeBacklog uses the ordinary seed entry point and the
// public Topic embedding text builder, with one bounded value/vector batch
// per owner at a time. Every owner retains room for its measured new values.
func SeedTopicReleaseUpgradeBacklog(tb testing.TB, dir string) {
	tb.Helper()
	s, err := store.Open(dir)
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	RecordTopicTx(tb, s)
	ctx, cancel := context.WithTimeout(context.Background(), topicReleaseSeedTimeout)
	defer cancel()
	if err := s.RecordTopicModelAtNormalStart(ctx, UpgradeFakeModelIDAlpha); err != nil {
		tb.Fatal(err)
	}
	ct, err := NewFakeConceptTable()
	if err != nil {
		tb.Fatal(err)
	}
	emb, err := NewUpgradeFakeEmbedder(UpgradeFakeModelIDAlpha, ct)
	if err != nil {
		tb.Fatal(err)
	}
	perOwner := TopicReleaseUpgradeBacklog / TopicReleaseOwnerCount
	for i, owner := range TopicReleaseOwners() {
		key, err := topickey.Parse("key", TopicReleaseKey(i))
		if err != nil {
			tb.Fatal(err)
		}
		for start := 0; start < perOwner; start += TopicEmbedMixedBatch {
			n := min(TopicEmbedMixedBatch, perOwner-start)
			values := make([]store.TopicSeedValue, n)
			vectors := map[int][]float32{}
			for j := range values {
				text := TopicReleaseValue(start + j)
				values[j] = store.TopicSeedValue{Bytes: []byte(text)}
				vectors[j], err = emb.EmbedOne(ctx, core.TopicEmbeddingText([]string{key.Written}, text))
				if err != nil {
					tb.Fatal(err)
				}
			}
			seed, err := s.TestOnlySeedTopicValues(ctx, store.TopicSeed{Owner: owner, Keys: []store.TopicSeedKey{{Written: key.Written, Folded: key.Folded}}, Values: values})
			if err != nil {
				tb.Fatal(err)
			}
			byNumber := map[int64][]float32{}
			for j, number := range seed.ValueNumbers {
				byNumber[number] = vectors[j]
			}
			if _, err := s.TestOnlySeedTopicVectors(ctx, store.TopicVectorSeed{Owner: owner, Model: UpgradeFakeModelIDAlpha, ValueNumbers: seed.ValueNumbers, Vector: func(number int64) []float32 { return byNumber[number] }}); err != nil {
				tb.Fatal(err)
			}
		}
	}
}
