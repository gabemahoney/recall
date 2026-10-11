package testkit

// Topic store state reads (SR-17.4, part): what a test or a launched
// process left in a state directory, read through the store's read-only
// test-support readers (store.ReadTopicStages, store.AnyTopicStageStaging,
// store.AnyTopicLeaseUnexpired), never raw SQL, so the schema's table and
// column names stay inside internal/store.
//
// Scope of this file: the owner write lease and its stages.
//
//   - TopicStagedWrite: whether any owner has a staged write.
//   - TopicLeaseUnexpired: whether any owner holds an unexpired lease as of
//     a time the caller passes, so an in-process test passes its store
//     clock's time and a subprocess test the wall clock.
//   - TopicStageStates: each stage record's id, kind and state.
//
// Every read opens the database read-only on its own connection: it never
// writes, creates or migrates the database, and never takes or waits on the
// write lock, so it is safe while a writer (a running serve, a held lock)
// is mid-transaction. A directory with no database reads as nothing staged
// and no lease. The readers span owners and return no owner, key, alias,
// value or cursor text, and a failure here prints none.
//
// Later Epics add the embedding-state, clean-up and chunk reads beside
// these, each a function over a state directory on the same pattern.

import (
	"context"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/store"
)

// topicStateReadTimeout bounds one state read. It is far below
// store.BusyTimeout, so a read that waited on the write lock would fail the
// test instead of passing slowly.
const topicStateReadTimeout = 2 * time.Second

// TopicStagedWrite reports whether any owner has a stage still staging in
// stateDir's database. It fails tb on a read error.
func TopicStagedWrite(tb testing.TB, stateDir string) bool {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), topicStateReadTimeout)
	defer cancel()
	staged, err := store.AnyTopicStageStaging(ctx, stateDir)
	if err != nil {
		tb.Fatalf("testkit.TopicStagedWrite: %v", err)
	}
	return staged
}

// TopicLeaseUnexpired reports whether any owner holds a lease that is
// unexpired at now in stateDir's database, by the store's expiry rule.
// period is the lease period the rule's two-periods bound uses; zero means
// the period this process's RECALL_TOPIC_LEASE_TTL_MS gives, else the
// default. It fails tb on a read error.
func TopicLeaseUnexpired(tb testing.TB, stateDir string, now time.Time, period time.Duration) bool {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), topicStateReadTimeout)
	defer cancel()
	held, err := store.AnyTopicLeaseUnexpired(ctx, stateDir, now, period)
	if err != nil {
		tb.Fatalf("testkit.TopicLeaseUnexpired: %v", err)
	}
	return held
}

// TopicStageStates returns every stage's id, kind and state in stage-id
// order from stateDir's database; empty (never nil) when there are none or
// no database. It fails tb on a read error.
func TopicStageStates(tb testing.TB, stateDir string) []store.TopicStageRecord {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), topicStateReadTimeout)
	defer cancel()
	stages, err := store.ReadTopicStages(ctx, stateDir)
	if err != nil {
		tb.Fatalf("testkit.TopicStageStates: %v", err)
	}
	return stages
}
