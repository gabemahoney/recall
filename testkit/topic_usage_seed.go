package testkit

// The usage-only Topic owner seed (Topics SRD SR-2.3, SR-5.9, SR-17.6;
// Epic 5b).
//
// Until Topic writes exist every owner's usage figures are zero, so "a
// caller reads exactly its own owner's record" cannot be told apart from
// reading another's. SeedTopicUsage writes one owner record's three
// usage counters directly (raw SQL against migration 015's topic_owners,
// in the upgrade_seed.go style), so a test gives each fixture owner a
// distinct figure set and checks it reads back its own.
//
// # Usage only
//
// The seed is for usage reads and nothing else. It writes the owner
// record alone: no Topic, key or value rows, and it bypasses the owner's
// lexical-index creation (SR-2.2), which only the store's own owner
// creation does. A seeded owner therefore holds counters no Topic
// backs; every other seeding need goes through SeedTopicsThroughCore
// (topic_add_fixture.go) or the store's test-only seeding entry point. This
// seed is not converged onto core add: it writes figures no real Topics
// back (the named sets are not what any key and value list would total), it
// takes a bare database handle where core add needs a store, a deployment
// and the admin secret, and acceptance tests call it into a served
// deployment that holds none of those. SeedTopicUsage therefore creates an
// owner record without its two per-owner indexes, so it must never share an
// owner with store.TestOnlySeedTopicValues or core add.
//
// # Figures
//
// TopicUsageBotOne, TopicUsageBotTwo and TopicUsageHuman are one named
// figure set per SR-17.2 fixture owner (bot A, bot B and the accepted
// human), each differing from the others in every counter, all within
// the documented default caps and the planted caps of
// topics_config_fixture.go, so no count literal appears outside testkit.
// TopicUsageSeeds lists them; SeedTopicUsageOwners seeds them all.
//
// TopicUsageResultKeys is SR-5.9's usage object keys, in order.

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"testing"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/store"
)

// TopicUsageSeed is one fixture owner and the usage counters a test
// seeds for it.
type TopicUsageSeed struct {
	// Name identifies the owner's role, for subtest names.
	Name string
	// Owner is the owner identity.
	Owner string
	// Usage is the seeded counters.
	Usage store.TopicUsage
}

// The named figure sets, one per SR-17.2 fixture owner (see the file
// comment).
var (
	// TopicUsageBotOne is bot A's (JSONLBotOne's) seeded usage.
	TopicUsageBotOne = TopicUsageSeed{Name: "bot A", Owner: JSONLPosterID(JSONLBotOne),
		Usage: store.TopicUsage{TopicsUsed: 3, ValuesUsed: 17, BytesUsed: 1229}}
	// TopicUsageBotTwo is bot B's (JSONLBotTwo's) seeded usage.
	TopicUsageBotTwo = TopicUsageSeed{Name: "bot B", Owner: JSONLPosterID(JSONLBotTwo),
		Usage: store.TopicUsage{TopicsUsed: 5, ValuesUsed: 29, BytesUsed: 2711}}
	// TopicUsageHuman is the accepted human's (JSONLHuman's) seeded
	// usage.
	TopicUsageHuman = TopicUsageSeed{Name: "human", Owner: JSONLPosterID(JSONLHuman),
		Usage: store.TopicUsage{TopicsUsed: 2, ValuesUsed: 11, BytesUsed: 613}}
)

// TopicUsageSeeds lists every named figure set.
var TopicUsageSeeds = []TopicUsageSeed{TopicUsageBotOne, TopicUsageBotTwo, TopicUsageHuman}

// TopicUsageSeedOf returns the named figure set of owner, and false when
// owner has none.
func TopicUsageSeedOf(owner string) (TopicUsageSeed, bool) {
	for _, s := range TopicUsageSeeds {
		if s.Owner == owner {
			return s, true
		}
	}
	return TopicUsageSeed{}, false
}

// TopicUsageResultKeys are the usage object's keys in SR-5.9's order:
// the whole object, nothing else.
var TopicUsageResultKeys = []string{
	"topics_used", "topics_limit",
	"values_used", "values_limit",
	"bytes_used", "bytes_limit",
}

// topicUsageUpsertSQL writes one owner record's usage counters, creating
// the record (every other column at its default) when the owner has
// none. Only that owner's row is touched.
const topicUsageUpsertSQL = `
INSERT INTO topic_owners (owner, topics_used, values_used, bytes_used)
VALUES (?, ?, ?, ?)
ON CONFLICT (owner) DO UPDATE SET
    topics_used = excluded.topics_used,
    values_used = excluded.values_used,
    bytes_used  = excluded.bytes_used`

// SeedTopicUsage sets owner's usage counters to u on db (a migrated
// database, at version 15 or later), creating its owner record when it
// has none, and touches no other owner's record. Usage only: see the
// file comment. Fails tb on any error.
func SeedTopicUsage(tb testing.TB, db *sql.DB, owner string, u store.TopicUsage) {
	tb.Helper()
	if db == nil {
		tb.Fatalf("testkit.SeedTopicUsage: nil db")
	}
	if owner == "" {
		tb.Fatalf("testkit.SeedTopicUsage: empty owner")
	}
	if u.TopicsUsed < 0 || u.ValuesUsed < 0 || u.BytesUsed < 0 {
		tb.Fatalf("testkit.SeedTopicUsage: figures %+v must be non-negative", u)
	}
	if _, err := db.ExecContext(context.Background(), topicUsageUpsertSQL,
		owner, u.TopicsUsed, u.ValuesUsed, u.BytesUsed); err != nil {
		// The owner is bound as an argument, never formatted into text.
		tb.Fatalf("testkit.SeedTopicUsage: write owner record: %v", err)
	}
}

// SeedTopicUsageStateDir is SeedTopicUsage over the database of
// stateDir, which must exist and be migrated. It opens its own
// connection with busy_timeout set first (store.BusyTimeout, as
// store.Open does), so it can write into a database a served deployment
// holds open, and closes it before returning.
func SeedTopicUsageStateDir(tb testing.TB, stateDir, owner string, u store.TopicUsage) {
	tb.Helper()
	// mode=rw opens without SQLITE_OPEN_CREATE: a missing database is an
	// error, never a new one. busy_timeout is the first pragma.
	q := url.Values{}
	q.Set("mode", "rw")
	q.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", store.BusyTimeout.Milliseconds()))
	q.Add("_pragma", "foreign_keys(ON)")
	db, err := sql.Open(store.DriverName, "file:"+config.DBPath(stateDir)+"?"+q.Encode())
	if err != nil {
		tb.Fatalf("testkit.SeedTopicUsageStateDir: open database: %v", err)
	}
	defer func() { _ = db.Close() }()
	SeedTopicUsage(tb, db, owner, u)
}

// SeedTopicUsageOwners seeds every TopicUsageSeeds figure set on db.
func SeedTopicUsageOwners(tb testing.TB, db *sql.DB) {
	tb.Helper()
	for _, s := range TopicUsageSeeds {
		SeedTopicUsage(tb, db, s.Owner, s.Usage)
	}
}
