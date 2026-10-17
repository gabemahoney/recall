package testkit

// Populations and seeding for the Topic read acceptance tests (get, list and
// owners; SR-9, SR-14.2). Sizes derive from core's DefaultK and MaxK, so a
// test never holds a count of its own; a population is written through core
// add as admin, over one open store of the deployment's database, so every
// owner record, index and row is the one a real add writes.

import (
	"context"
	"sort"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
)

// TopicReadChainSize is the item count of a chain over several default
// pages: two full pages and a short third.
func TopicReadChainSize() int { return 2*core.DefaultK + 3 }

// TopicReadSmallSize is the single-Topic, single-owner startup control.
func TopicReadSmallSize() int { return 1 }

// TopicReadLargeSize is one more than the largest page, so a page of the
// largest size has_more and a second page holds one item.
func TopicReadLargeSize() int { return core.MaxK + 1 }

// TopicReadLargeCaps is the default caps with max_topics raised to hold
// TopicReadLargeSize Topics and the one more the placeholder key makes.
func TopicReadLargeCaps() TopicsCaps {
	return TopicsConfigDefaults().With(TopicsConfigKeyMaxTopics, int64(TopicReadLargeSize()+1))
}

// TopicReadValues returns n pairwise distinct valid values.
func TopicReadValues(n int) [][]byte { return TopicStoreValues(n, TopicStoreValueMinSize) }

// TopicReadValueSeeds returns seeds that, added in order, give one Topic of
// key the n values of TopicReadValues: each seed is one add of at most
// core.TopicPerCallItemLimit values, so none runs staged.
func TopicReadValueSeeds(key string, n int) []TopicCoreSeed {
	values := TopicReadValues(n)
	var out []TopicCoreSeed
	for len(values) > 0 {
		m := min(len(values), core.TopicPerCallItemLimit)
		out = append(out, TopicCoreSeed{Key: key, Values: values[:m]})
		values = values[m:]
	}
	return out
}

// TopicReadTopicSeeds returns n seeds, each a distinct Topic holding one
// value; their display keys sort in index order.
func TopicReadTopicSeeds(n int) []TopicCoreSeed { return TopicCoreSeedsOfKeys(TopicAddKeys(n)) }

// TopicReadPagePopulation gives one read exactly n items, without building
// populations the operation never reads. Owners still have real Topics and
// indexes; get needs only one owner and Topic, list only one owner.
func TopicReadPagePopulation(op TopicOp, n int) ([]TopicOwnerSeed, []string) {
	switch op {
	case TopicOpGet:
		return []TopicOwnerSeed{{Owner: RosterBotFresh.Poster, Seeds: TopicReadValueSeeds(TopicKeyPlaceholder, n)}}, TopicItemStrings(TopicReadValues(n))
	case TopicOpList:
		var items []string
		for _, key := range TopicAddKeys(n) {
			items = append(items, TopicListItem(key, nil, 1))
		}
		return []TopicOwnerSeed{{Owner: RosterBotFresh.Poster, Seeds: TopicReadTopicSeeds(n)}}, items
	case TopicOpOwners:
		sets := TopicReadOwnerSets(n)
		return sets, TopicReadOwnerItems(sets...)
	default:
		panic("testkit.TopicReadPagePopulation: not a paged read")
	}
}

// TopicOwnerSeed is one owner's Topics to seed.
type TopicOwnerSeed struct {
	Owner string
	Seeds []TopicCoreSeed
}

// TopicReadOwnerSets returns one set per owner of TopicOwnerIdentities(n),
// each holding one Topic of one value.
func TopicReadOwnerSets(n int) []TopicOwnerSeed {
	owners := TopicOwnerIdentities(n)
	out := make([]TopicOwnerSeed, n)
	for i, o := range owners {
		out[i] = TopicOwnerSeed{Owner: o, Seeds: TopicReadTopicSeeds(1)}
	}
	return out
}

// TopicReadOwnerRow is the owners row of a set: Topics counted by distinct
// key, values and bytes (the key once, then every value) as the add stores
// them. Values of one key are assumed distinct across its seeds.
func TopicReadOwnerRow(set TopicOwnerSeed) core.TopicOwnerRow {
	row := core.TopicOwnerRow{Owner: set.Owner}
	seen := map[string]bool{}
	for _, s := range set.Seeds {
		if !seen[s.Key] {
			seen[s.Key] = true
			row.Topics++
			row.BytesUsed += int64(len(s.Key))
		}
		for _, v := range s.Values {
			row.ValuesUsed++
			row.BytesUsed += int64(len(v))
		}
	}
	return row
}

// TopicReadOwnerItems is the owners chain of sets, as TopicPageItems gives
// it: ascending bytewise by owner.
func TopicReadOwnerItems(sets ...TopicOwnerSeed) []string {
	rows := make([]core.TopicOwnerRow, len(sets))
	for i, s := range sets {
		rows[i] = TopicReadOwnerRow(s)
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Owner < rows[j].Owner })
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = TopicOwnerItem(r)
	}
	return out
}

// SeedTopics creates every owner's Topics through core add, as admin, over
// one open store of the deployment's database, under caps (which must match
// the topics.yaml serve will read). Call it while serve is stopped: before
// the first Start of a NoStart deployment, or between Stop and Start. Fails
// tb on any refusal.
func (d *MatrixDeployment) SeedTopics(tb testing.TB, caps TopicsCaps, sets ...TopicOwnerSeed) {
	tb.Helper()
	if d.Serve != nil {
		tb.Fatalf("testkit: SeedTopics: serve is running; seed before Start")
	}
	ctx := context.Background()
	dep, err := core.ResolveTopicDeploymentStateDir(ctx, d.StateDir)
	if err != nil {
		tb.Fatalf("testkit: SeedTopics: resolve the deployment: %v", err)
	}
	dep.AdminSecret = config.ClassifyAdminSecret(d.Secrets.AdminSecret.Reveal())
	s, err := store.Open(d.StateDir)
	if err != nil {
		tb.Fatalf("testkit: SeedTopics: open the store: %v", err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			tb.Fatalf("testkit: SeedTopics: close the store: %v", err)
		}
	}()
	for _, set := range sets {
		SeedTopicsThroughCore(tb, s, dep, d.Secrets.AdminSecret.Reveal(), set.Owner, set.Seeds, core.WithTopicsConfig(caps.Config()))
	}
}

// TopicReadBudget is a page size and a chain budget for a population of
// TopicReadChainSize items: the budget ends the chain on a short page
// (K, K, then half of K) while items remain.
func TopicReadBudget() (k, maxTotal int64) {
	k = int64(core.DefaultK / 2)
	return k, 2*k + k/2
}
