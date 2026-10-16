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
// count includes only the backlog; a caller adding a measured value leaves
// room for it within TopicReleaseBacklogSize.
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
