package store

// Scope: the read-only Topic state readers (ReadTopicStages,
// AnyTopicStageStaging, AnyTopicLeaseUnexpired in topic_lease.go and
// ReadTopicEmbeddingStateFromDir in topic_embedstate.go) over a
// database that predates migration 015: each reads empty or false with no
// error, and the file's bytes and user_version are unchanged.
//
// Not here: the readers over a current database (topic_lease_test.go, in
// package store_test, through testkit).

import (
	"context"
	"reflect"
	"testing"
	"time"
)

func TestTopicStateReaders_PreTopicDatabaseReadsNothingUntouched(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db := rawOpenMigratedTo(t, dir, cs015Version-1)
	csSeedPreTopics(t, db)
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	before, version := roDBFile(t, dir)
	if version != cs015Version-1 {
		t.Fatalf("precondition: user_version = %d, want %d", version, cs015Version-1)
	}

	if got, err := ReadTopicStages(ctx, dir); err != nil || got == nil || len(got) != 0 {
		t.Errorf("ReadTopicStages = (%#v, %v), want empty, not nil, and no error", got, err)
	}
	if got, err := AnyTopicStageStaging(ctx, dir); err != nil || got {
		t.Errorf("AnyTopicStageStaging = (%v, %v), want false and no error", got, err)
	}
	if got, err := AnyTopicLeaseUnexpired(ctx, dir, time.Now(), 0); err != nil || got {
		t.Errorf("AnyTopicLeaseUnexpired = (%v, %v), want false and no error", got, err)
	}
	if got, err := ReadTopicEmbeddingStateFromDir(ctx, dir); err != nil || !reflect.DeepEqual(got, TopicEmbeddingState{Phase: TopicPhaseSteady, ModelList: []string{}}) {
		t.Errorf("ReadTopicEmbeddingStateFromDir = (%+v, %v), want empty steady state", got, err)
	}
	if got, err := TestOnlyTopicVectorCountFromDir(ctx, dir, ""); err != nil || got != 0 {
		t.Errorf("pre-Topics vector count=%d %v", got, err)
	}
	if got, err := TestOnlyTopicMissingVectorCountFromDir(ctx, dir); err != nil || got != 0 {
		t.Errorf("pre-Topics missing count=%d %v", got, err)
	}
	if got, err := TestOnlyTopicVectorSlotsFromDir(ctx, dir, "", 0, ""); err != nil || len(got) != 0 {
		t.Errorf("pre-Topics vector slots count=%d err=%v", len(got), err)
	}
	roAssertFileUnchanged(t, dir, before, version)
}
