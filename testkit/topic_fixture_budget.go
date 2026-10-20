//go:build release

package testkit

import (
	"time"

	"github.com/gabemahoney/recall/internal/store"
)

const (
	// Phase-end deletion, steady-start deletion, and stale-current deletion
	// each remove one vector per value across the full seven-owner population.
	// Passes share the merge's private 32-vector operating allowance.
	topicLockFullVectorPasses    = 3
	topicLockPassDeletionBatches = (TopicPerfTotalValues + topicLockMergeBatchValues - 1) / topicLockMergeBatchValues
	// The stale pass also walks the retained current live rows, which require
	// no deletion. Match store's private topicPassBatchRows allowance.
	topicLockPassReadRows       = min(store.TopicValueReadBound, store.TopicRowBudget-store.TopicVectorCap, store.TopicVectorCap, 64)
	topicLockStaleReadBatches   = (TopicPerfTotalValues + topicLockPassReadRows - 1) / topicLockPassReadRows
	topicLockPassStateBatches   = topicLockFullVectorPasses + 1 // final empty batches and phase end
	topicLockFixturePassBatches = topicLockFullVectorPasses*topicLockPassDeletionBatches + topicLockStaleReadBatches + topicLockPassStateBatches
	topicLockFixturePassBudget  = time.Duration(topicLockFixturePassBatches) * (store.TopicBatchSpacing + store.TopicHoldLimit)
	topicLockFixtureChurnBudget = TopicLockRounds * 12 * time.Minute
	topicLockFixtureMergeBudget = 2 * 13 * time.Minute
	topicLockFixtureOtherBudget = 45 * time.Minute
	topicLockFixtureWorkBudget  = topicLockFixturePassBudget + topicLockFixtureChurnBudget + topicLockFixtureMergeBudget + topicLockFixtureOtherBudget
)

// TopicLockFixtureTimeout covers the complete SR-16.2 workload from fixture
// creation. Every pass batch gets one spacing interval plus the full permitted
// hold, following the merge call budget above. Gate #5 (b.bd4) observed about
// 200 vector deletions/s, versus 32/150ms = 213/s from spacing alone; the added
// hold allowance covers slower batches without relaxing their hold assertion.
//
// The same gate measured four churn rounds at 10m17s–11m9s and two merge
// windows at 12m15s and 9m45s: reserve 12m per round and 13m per merge. Other
// measured windows totaled about 39m, including the 19m10s full-Topic alias
// change and 6m40s full-population restore. Reserve 45m for those windows,
// setup, stopped pass seeding, restarts, cleanup and final checks. The overall
// 1.5x margin covers contention, partial batches, and unmeasured later phases.
// This is a safety deadline, not a performance assertion or a measured complete
// runtime; all workload, hold, spacing and per-operation bounds remain intact.
const TopicLockFixtureTimeout = 3 * topicLockFixtureWorkBudget / 2
