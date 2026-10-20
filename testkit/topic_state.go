package testkit

// Topic store state reads (SR-17.4, part): what a test or a launched
// process left in a state directory, read through the store's read-only
// test-support readers (store.ReadTopicStages, store.AnyTopicStageStaging,
// store.AnyTopicLeaseUnexpired), never raw SQL, so the schema's table and
// column names stay inside internal/store.
//
// Scope of this file: the owner write lease, its stages, model bookkeeping
// and vector-space chunk metadata. TopicVectorPartitions and
// TopicVectorSpaceOutstanding use the store's read-only chunk reader;
// CheckTopicChunkBound applies the shared exact bound and empty-partition rule.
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
// Clean-up reads (SR-17.4, part: Epic 8's clean-up-outstanding reads):
//
//   - TopicCleanupOutstanding: whether any owner has clean-up outstanding
//     (the rows of values no longer live, abandoned stages' included; the
//     marks of abandoned removes and merges and of published adds; deferred
//     merge moves and empty merged-away records; the records that
//     describe nothing), empty older chunks or over-threshold vector
//     partitions, and the first kind of it. TopicCleanupOutstandingForOwner
//     scopes that same read to one owner, without creating a missing owner.
//   - TopicCleanupHoldFile, TopicCleanupHoldEnv and ReleaseTopicCleanupHold are
//     the clean-up pause seam (worker.TopicCleanupPauseEnvVar) as a launcher
//     uses it: a test-owned path that does not exist, the environment entry
//     naming it (ServeOptions.TopicCleanupHold sets it for serve), and the
//     release, which creates the file. The sweep is never held by it.
//   - SeedTopicBackgroundWork leaves work for the Topic background loop in a
//     state directory before a runtime opens it: one owner's abandoned add
//     stage (clean-up of every kind it leaves outstanding) and another's
//     staging add whose lease expired a period ago (for the sweep).
//   - WaitTopicCleanupDone polls that read under a wall-clock deadline and
//     fails naming row work or vector space with numeric partition counts.
//   - CheckTopicConsistency reads usage and counts and the Topics through the
//     store's reads and fails the test unless every owner's usage counters
//     equal the totals recomputed from its live values and keys, no value or
//     key row lacks its Topic record, no index row points at nothing (store.ReadTopicIndexOrphans),
//     and no clean-up is outstanding. It
//     reads in several snapshots, so call it when no writer or clean-up runs.
//
// TopicCurrentModel reads the durable current Topic model; an empty string
// means none has been recorded. Chunk reads join these when needed.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
)

// topicStateReadTimeout bounds one state read. It is far below
// store.BusyTimeout, so a read that waited on the write lock would fail the
// test instead of passing slowly.
const topicStateReadTimeout = 2 * time.Second

// WaitTopicMessageUpgrade waits for durable entry, independently of HTTP
// readiness. A failure to enter, a wrong target or an already-drained upgrade
// never satisfies the waiting-work premise.
func WaitTopicMessageUpgrade(tb testing.TB, stateDir, model string) {
	tb.Helper()
	insp, err := store.OpenReadOnly(stateDir)
	if err != nil {
		tb.Fatalf("testkit.WaitTopicMessageUpgrade: %v", err)
	}
	defer insp.Close()
	WaitTopicCondition(tb, "durable message upgrade entry with waiting work", func() (bool, string) {
		row := ReadUpgradeStateRow(tb, insp.DB())
		state := TopicEmbeddingSnapshot(tb, stateDir)
		return row.InProgress && row.Done < row.Total && row.TargetModelID == model &&
				state.Phase == store.TopicPhaseMessageUpgrade && state.CurrentModel == model,
			fmt.Sprintf("message=%+v Topic=%+v", row, state)
	})
}

// TopicEmbeddingSnapshot reads the complete durable embedding record through
// the read-only store accessor. No database is created or migrated.
func TopicEmbeddingSnapshot(tb testing.TB, stateDir string) store.TopicEmbeddingState {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), ProbeBackstopTimeout)
	defer cancel()
	state, err := store.ReadTopicEmbeddingStateFromDir(ctx, stateDir)
	if err != nil {
		tb.Fatalf("testkit.TopicEmbeddingSnapshot: %v", err)
	}
	return state
}

// WaitTopicEmbeddingState waits for a named condition and reports the last
// complete snapshot and numeric pass progress over time if its wall-clock
// deadline expires.
func WaitTopicEmbeddingState(tb testing.TB, stateDir, condition string, accepts func(store.TopicEmbeddingState) bool) store.TopicEmbeddingState {
	tb.Helper()
	return waitTopicEmbeddingState(tb, stateDir, condition, TopicPauseWaitDeadline, accepts)
}

func waitTopicEmbeddingState(tb testing.TB, stateDir, condition string, timeout time.Duration, accepts func(store.TopicEmbeddingState) bool) store.TopicEmbeddingState {
	tb.Helper()
	var last store.TopicEmbeddingState
	progress := topicPassObservations{started: time.Now()}
	waitTopicCondition(tb, condition, timeout, func() (bool, string) {
		last = TopicEmbeddingSnapshot(tb, stateDir)
		diagnostic := progress.observe(time.Now(), last)
		return accepts(last), diagnostic
	})
	return last
}

// Keep the first observation and recent ten-second samples, plus the latest
// read. This exposes cursor movement and resets without growing diagnostics
// with every poll or printing pointer addresses instead of rows.
type topicPassObservations struct {
	started    time.Time
	samples    []string
	lastSample time.Time
}

func (p *topicPassObservations) observe(now time.Time, s store.TopicEmbeddingState) string {
	position := func(n *int64) string {
		if n == nil {
			return "NULL"
		}
		return fmt.Sprint(*n)
	}
	latest := fmt.Sprintf("elapsed=%s deletion_row=%s stale_row=%s obsolete_models=%d stale_note=%t",
		now.Sub(p.started).Round(time.Millisecond), position(s.DeletionPassProgress), position(s.StalePassProgress), len(s.ModelList), s.StaleVectorModel != "")
	if len(p.samples) == 0 || now.Sub(p.lastSample) >= 10*time.Second {
		p.samples = append(p.samples, latest)
		p.lastSample = now
		if len(p.samples) > 12 {
			p.samples = append(p.samples[:1], p.samples[2:]...)
		}
	}
	return fmt.Sprintf("last embedding state: current_model=%q phase=%q phase_number=%d upgrade_start_number=%s model_list=%q stale_vector_model=%q; pass observations: [%s; latest: %s]",
		s.CurrentModel, s.Phase, s.PhaseNumber, position(s.UpgradeStartNumber), s.ModelList, s.StaleVectorModel, strings.Join(p.samples, "; "), latest)
}

// TopicVectorCount reads existing vectors for model across all owners without
// creating a database or retaining a transaction between observations.
func TopicVectorCount(tb testing.TB, stateDir, model string) int64 {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), ProbeBackstopTimeout)
	defer cancel()
	n, err := store.TestOnlyTopicVectorCountFromDir(ctx, stateDir, model)
	if err != nil {
		tb.Fatalf("testkit.TopicVectorCount: %v", err)
	}
	return n
}

// TopicMissingVectorCount reads value records whose recorded vector is absent,
// across all owners, from an existing database through the read-only reader.
func TopicMissingVectorCount(tb testing.TB, stateDir string) int64 {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), ProbeBackstopTimeout)
	defer cancel()
	n, err := store.TestOnlyTopicMissingVectorCountFromDir(ctx, stateDir)
	if err != nil {
		tb.Fatalf("testkit.TopicMissingVectorCount: %v", err)
	}
	return n
}

// WaitTopicPassesDone waits for both the obsolete-model list and stale note to
// clear under the served workload's backstop. Globally spaced vector batches
// can outlast the generic condition wait even with fake models. Diagnostics
// include the full snapshot and numeric cursor history.
func WaitTopicPassesDone(tb testing.TB, stateDir string) store.TopicEmbeddingState {
	tb.Helper()
	return waitTopicEmbeddingState(tb, stateDir, "Topic vector passes finished", TopicPassServedUpgradeWait, func(s store.TopicEmbeddingState) bool {
		return len(s.ModelList) == 0 && s.StaleVectorModel == ""
	})
}

// TopicCurrentModel reads only an existing database through the store's
// read-only accessor. It never creates or migrates a missing database.
func TopicCurrentModel(tb testing.TB, stateDir string) string {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), topicStateReadTimeout)
	defer cancel()
	state, err := store.ReadTopicEmbeddingStateFromDir(ctx, stateDir)
	if err != nil {
		tb.Fatalf("testkit.TopicCurrentModel: %v", err)
	}
	return state.CurrentModel
}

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

// TopicCleanupOutstanding reports row or vector-space clean-up in an existing
// database. Row work keeps its existing order; empty older chunks precede
// over-threshold partitions. Missing databases have no outstanding work.
func TopicCleanupOutstanding(tb testing.TB, stateDir string) (store.TopicCleanupKind, bool) {
	tb.Helper()
	kind, outstanding, _ := topicCleanupOutstanding(tb, stateDir, nil)
	return kind, outstanding
}

// TopicCleanupOutstandingForOwner scopes the combined read to one owner,
// without creating a missing owner or including another owner's partitions.
func TopicCleanupOutstandingForOwner(tb testing.TB, stateDir, owner string) (store.TopicCleanupKind, bool) {
	tb.Helper()
	kind, outstanding, _ := topicCleanupOutstanding(tb, stateDir, &owner)
	return kind, outstanding
}

// TopicRowCleanupOutstanding is the row-only discovery, independent of chunk
// reclamation and of the KNN condition for vectors of no-longer-live values.
func TopicRowCleanupOutstanding(tb testing.TB, stateDir string) (store.TopicCleanupKind, bool) {
	tb.Helper()
	return topicRowCleanupOutstanding(tb, stateDir, nil)
}

// TopicRowCleanupOutstandingForOwner scopes row-only discovery to one owner.
func TopicRowCleanupOutstandingForOwner(tb testing.TB, stateDir, owner string) (store.TopicCleanupKind, bool) {
	tb.Helper()
	return topicRowCleanupOutstanding(tb, stateDir, &owner)
}

func topicCleanupOutstanding(tb testing.TB, stateDir string, owner *string) (store.TopicCleanupKind, bool, string) {
	tb.Helper()
	if kind, outstanding := topicRowCleanupOutstanding(tb, stateDir, owner); outstanding {
		return kind, true, fmt.Sprintf("row work outstanding, first kind %q", kind)
	}
	ownerFilter := ""
	if owner != nil {
		if *owner == "" {
			return "", false, ""
		}
		ownerFilter = *owner
	}
	state := topicVectorSpace(tb, stateDir, ownerFilter)
	for _, kind := range []store.TopicTxKind{store.TopicTxChunkDeletion, store.TopicTxCompaction} {
		for i, p := range state.Partitions {
			if (kind == store.TopicTxChunkDeletion && p.EmptyOlderChunks > 0) || (kind == store.TopicTxCompaction && p.OverThreshold) {
				return store.TopicCleanupKind(kind), true, fmt.Sprintf("vector space outstanding, kind %q, partition %d: chunks=%d slots=%d valid=%d empty_older=%d", kind, i, p.Chunks, p.Slots, p.ValidVectors, p.EmptyOlderChunks)
			}
		}
	}
	return "", false, ""
}

func topicRowCleanupOutstanding(tb testing.TB, stateDir string, owner *string) (store.TopicCleanupKind, bool) {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), topicStateReadTimeout)
	defer cancel()
	s, err := store.OpenReadOnly(stateDir)
	if errors.Is(err, store.ErrNoDatabase) {
		return "", false
	}
	if err != nil {
		tb.Fatalf("testkit.TopicRowCleanupOutstanding: %v", err)
	}
	defer func() { _ = s.Close() }()
	var work store.TopicCleanupWork
	var found bool
	if owner != nil {
		work, found, err = s.FindTopicCleanupForOwner(ctx, *owner)
	} else {
		work, found, err = s.FindTopicCleanup(ctx)
	}
	if err != nil {
		tb.Fatalf("testkit.TopicRowCleanupOutstanding: %v", err)
	}
	return work.Kind, found
}

// WaitTopicCleanupDone polls the combined read under TopicPauseWaitDeadline.
// Diagnostics distinguish row work from vector space and give only numeric
// partition positions/counts, never owner, model, key or value text.
func WaitTopicCleanupDone(tb testing.TB, stateDir string) {
	tb.Helper()
	waitTopicCleanupDone(tb, stateDir, nil)
}

// WaitTopicCleanupDoneForOwner waits for only owner's row and vector work.
func WaitTopicCleanupDoneForOwner(tb testing.TB, stateDir, owner string) {
	tb.Helper()
	waitTopicCleanupDone(tb, stateDir, &owner)
}

func waitTopicCleanupDone(tb testing.TB, stateDir string, owner *string) {
	tb.Helper()
	WaitTopicCondition(tb, "Topic clean-up finished", func() (bool, string) {
		_, outstanding, diagnostic := topicCleanupOutstanding(tb, stateDir, owner)
		return !outstanding, diagnostic
	})
}

// TopicCountOf is how many live Topics owner has in stateDir's database (the
// first list page's rows: tests keep far fewer than a page). A directory with
// no database reads as none. It fails tb on a read error.
func TopicCountOf(tb testing.TB, stateDir, owner string) int {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), topicStateReadTimeout)
	defer cancel()
	s, err := store.OpenReadOnly(stateDir)
	if errors.Is(err, store.ErrNoDatabase) {
		return 0
	}
	if err != nil {
		tb.Fatalf("testkit.TopicCountOf: %v", err)
	}
	defer func() { _ = s.Close() }()
	page, err := s.ReadTopicList(ctx, store.TopicListQuery{Owner: owner, Limit: topicConsistencyPage})
	if err != nil {
		tb.Fatalf("testkit.TopicCountOf: %v", err)
	}
	return len(page.Topics)
}

// topicConsistencyPage is the page size of the consistency read's walks.
const topicConsistencyPage = 500

// CheckTopicConsistency fails tb unless stateDir's database is consistent
// once clean-up is done: for every owner the usage counters equal the totals
// recomputed from the live Topics (their live values, the bytes of those
// values and of every key written), no value or key row lacks its Topic
// record, and no clean-up is outstanding.
func CheckTopicConsistency(tb testing.TB, stateDir string) {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*topicStateReadTimeout)
	defer cancel()
	s, err := store.OpenReadOnly(stateDir)
	if errors.Is(err, store.ErrNoDatabase) {
		return
	}
	if err != nil {
		tb.Fatalf("testkit.CheckTopicConsistency: %v", err)
	}
	defer func() { _ = s.Close() }()
	fail := func(err error) {
		tb.Helper()
		tb.Fatalf("testkit.CheckTopicConsistency: %v", err)
	}
	if kind, outstanding := TopicCleanupOutstanding(tb, stateDir); outstanding {
		tb.Errorf("testkit.CheckTopicConsistency: clean-up outstanding, first kind %q", kind)
	}
	var owners []store.TopicOwnerRow
	for after := ""; ; {
		page, err := s.ReadTopicOwners(ctx, store.TopicOwnersQuery{AfterOwner: after, Limit: topicConsistencyPage})
		if err != nil {
			fail(err)
		}
		owners = append(owners, page.Owners...)
		if !page.More || len(page.Owners) == 0 {
			break
		}
		after = page.Owners[len(page.Owners)-1].Owner
	}
	for i, o := range owners {
		var want store.TopicUsage
		for after := ""; ; {
			page, err := s.ReadTopicList(ctx, store.TopicListQuery{Owner: o.Owner, AfterKey: after, Limit: topicConsistencyPage})
			if err != nil {
				fail(err)
			}
			for _, row := range page.Topics {
				want.TopicsUsed++
				got, err := topicLiveTotals(ctx, s, o.Owner, row.FoldedKey)
				if err != nil {
					fail(err)
				}
				want.ValuesUsed += got.ValuesUsed
				want.BytesUsed += got.BytesUsed
				if got.ValuesUsed != row.Values {
					tb.Errorf("testkit.CheckTopicConsistency: owner %d: a Topic's count says %d values, its live values number %d", i, row.Values, got.ValuesUsed)
				}
			}
			if !page.More || len(page.Topics) == 0 {
				break
			}
			after = page.Topics[len(page.Topics)-1].FoldedKey
		}
		if o.Usage != want {
			tb.Errorf("testkit.CheckTopicConsistency: owner %d: usage counters %+v, recomputed from live values and keys %+v", i, o.Usage, want)
		}
	}
	var orphanValues, orphanKeys int64
	if err := s.DB().QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM topic_values v WHERE NOT EXISTS (SELECT 1 FROM topics t WHERE t.topic_id = v.topic_id)),
		(SELECT COUNT(*) FROM topic_keys k WHERE NOT EXISTS (SELECT 1 FROM topics t WHERE t.topic_id = k.topic_id))`).
		Scan(&orphanValues, &orphanKeys); err != nil {
		fail(err)
	}
	if orphanValues != 0 || orphanKeys != 0 {
		tb.Errorf("testkit.CheckTopicConsistency: %d value rows and %d key rows have no Topic record", orphanValues, orphanKeys)
	}
	orphans, err := store.ReadTopicIndexOrphans(ctx, stateDir)
	if err != nil {
		fail(err)
	}
	for _, o := range orphans {
		if o.ValueIndexRows != 0 || o.KeyDocuments != 0 {
			tb.Errorf("testkit.CheckTopicConsistency: owner number %d: %d value-index rows with no value row, %d key documents with no existing Topic",
				o.Owner, o.ValueIndexRows, o.KeyDocuments)
		}
	}
}

// topicLiveTotals recomputes one Topic's live values and bytes (its live
// values' bytes plus every key written) from the store's get reads.
func topicLiveTotals(ctx context.Context, s *store.Store, owner, foldedKey string) (store.TopicUsage, error) {
	var out store.TopicUsage
	for after, first := int64(-1), true; ; {
		page, err := s.ReadTopicGet(ctx, store.TopicGetQuery{Owner: owner, FoldedKey: foldedKey, AfterPosition: after, Limit: topicConsistencyPage})
		if err != nil {
			return out, err
		}
		if !page.Found {
			return out, errors.New("a listed Topic is not found by its key")
		}
		if first {
			out.BytesUsed += int64(len(page.DisplayKey))
			for _, a := range page.Aliases {
				out.BytesUsed += int64(len(a))
			}
			first = false
		}
		for _, v := range page.Values {
			out.ValuesUsed++
			out.BytesUsed += int64(len(v.Bytes))
		}
		if !page.More || len(page.Values) == 0 {
			return out, nil
		}
		after = page.Values[len(page.Values)-1].Position
	}
}

// TopicCleanupHoldFile names a clean-up hold file under the test's temporary
// directory. The file does not exist: clean-up batches stay held until
// ReleaseTopicCleanupHold. The path is removed with the test's directory.
func TopicCleanupHoldFile(tb testing.TB) string {
	tb.Helper()
	return filepath.Join(tb.TempDir(), "topic-cleanup-hold")
}

// TopicCleanupHoldEnv is the environment entry ("NAME=value") that holds a
// serve's Topic clean-up batches until path exists.
func TopicCleanupHoldEnv(path string) string {
	return worker.TopicCleanupPauseEnvVar + "=" + path
}

// ReleaseTopicCleanupHold releases the hold named by path by creating the
// file. Creating it twice is harmless.
func ReleaseTopicCleanupHold(tb testing.TB, path string) {
	tb.Helper()
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		tb.Fatalf("testkit.ReleaseTopicCleanupHold: %v", err)
	}
}

// topicBackgroundValues is how many values SeedTopicBackgroundWork stages.
const topicBackgroundValues = 3

// SeedTopicBackgroundWork leaves work for the Topic background loop in
// stateDir's database (created if there is none): owner one's add stage
// released, so its values, stage record and Topic record are outstanding
// clean-up, and owner two's add stage left staging with a lease that expired
// a lease period ago on the wall clock, for the expired-lease sweep. Nothing
// is held open: the store is closed on return. It fails tb on any error.
func SeedTopicBackgroundWork(tb testing.TB, stateDir string) {
	tb.Helper()
	ctx := context.Background()
	s, err := store.Open(stateDir)
	if err != nil {
		tb.Fatalf("testkit.SeedTopicBackgroundWork: open: %v", err)
	}
	defer func() { _ = s.Close() }()
	stage := func(owner string) *store.StagedTopicAdd {
		tb.Helper()
		a, err := s.BeginStagedTopicAdd(ctx, store.TopicAddRequest{
			Owner:  owner,
			Key:    store.TopicAddKey(TopicStoreKeys[0]),
			Values: TopicStoreValues(topicBackgroundValues, TopicStoreValueMinSize),
		})
		if err != nil {
			tb.Fatalf("testkit.SeedTopicBackgroundWork: begin: %v", err)
		}
		if err := a.Check(ctx, func(store.TopicAddFacts) bool { return true }); err != nil {
			tb.Fatalf("testkit.SeedTopicBackgroundWork: check: %v", err)
		}
		if err := a.Stage(ctx); err != nil {
			tb.Fatalf("testkit.SeedTopicBackgroundWork: stage: %v", err)
		}
		return a
	}
	// Owner two's lease is taken on a clock a period behind the wall clock,
	// so its recorded expiry is already past; the stage stays staging. It goes
	// first: a batch spacing record written on the stepped-back clock is long
	// past on the real one.
	past := s.TopicLeasePeriod()
	s.SetClock(func() time.Time { return time.Now().Add(-past - time.Second) })
	stage(JSONLPosterID(JSONLBotTwo))
	s.SetClock(time.Now)
	if err := stage(JSONLPosterID(JSONLBotOne)).Release(ctx); err != nil {
		tb.Fatalf("testkit.SeedTopicBackgroundWork: release: %v", err)
	}
}

// TopicAwaitingPurge verifies the persisted counter against the independent
// recomputation in the same read-only snapshot, without repairing either.
func TopicAwaitingPurge(tb testing.TB, stateDir, owner string) store.TopicAwaitingPurgeVerification {
	tb.Helper()
	v, err := store.ReadTopicAwaitingPurgeStateDir(context.Background(), stateDir, owner)
	if err != nil {
		tb.Fatal(err)
	}
	if v.Count != v.Recomputed {
		tb.Fatal(fmt.Sprintf("awaiting purge: persisted %d, recomputed %d", v.Count, v.Recomputed))
	}
	return v
}

// TopicEmbeddingCounts uses the existing status predicates through a read-only
// open. It includes exact optional phase progress from the public API;
// backlog membership stays in the store's model lifecycle/status logic.
func TopicEmbeddingCounts(tb testing.TB, stateDir string) store.TopicAdminStatus {
	tb.Helper()
	s, err := store.OpenReadOnly(stateDir)
	if errors.Is(err, store.ErrNoDatabase) {
		return store.TopicAdminStatus{}
	}
	if err != nil {
		tb.Fatal(err)
	}
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), ProbeBackstopTimeout)
	defer cancel()
	counts, err := s.ReadTopicAdminStatus(ctx)
	if err != nil {
		tb.Fatal(err)
	}
	return counts
}

// WaitTopicEmbeddingCounts reports the target and last figures on timeout.
func WaitTopicEmbeddingCounts(tb testing.TB, stateDir, target string, accepts func(store.TopicAdminStatus) bool) store.TopicAdminStatus {
	tb.Helper()
	var last store.TopicAdminStatus
	WaitTopicCondition(tb, target, func() (bool, string) {
		last = TopicEmbeddingCounts(tb, stateDir)
		return accepts(last), fmt.Sprintf("last counts: %+v; phase: %+v", last, last.ReembedPhase)
	})
	return last
}

// WaitTopicEmbedded waits until live pending values have a current vector.
// Key-change re-embedding and upgrade backlog are separate producers; callers
// asserting failed or stale outcomes use WaitTopicEmbeddingCounts.
func WaitTopicEmbedded(tb testing.TB, stateDir string) {
	tb.Helper()
	WaitTopicEmbeddingCounts(tb, stateDir, "Topic values embedded", func(s store.TopicAdminStatus) bool { return s.Pending == 0 && s.Failed == 0 })
}

// WaitTopicAwaitingDrained observes only the caller's public status block.
// Owners need no admin secret and never wait for another owner's backlog.
func WaitTopicAwaitingDrained(tb testing.TB, h *ServeHarness, caller SurfaceCaller) {
	tb.Helper()
	WaitTopicCondition(tb, "caller's Topic key changes re-embedded", func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), ProbeBackstopTimeout)
		defer cancel()
		s, err := RunMCPStatusCaller(ctx, h, caller)
		if err != nil {
			return false, err.Error()
		}
		if s.Topics == nil {
			return false, "Topic status block absent"
		}
		if s.Topics.Owner != nil {
			return s.Topics.Owner.AwaitingReembed == 0, fmt.Sprintf("owner awaiting=%d", s.Topics.Owner.AwaitingReembed)
		}
		if s.Topics.Admin != nil {
			return s.Topics.Admin.AwaitingReembed == 0, fmt.Sprintf("admin awaiting=%d", s.Topics.Admin.AwaitingReembed)
		}
		return false, "Topic status audience absent"
	})
}

// WaitTopicReembedded waits for exact current-phase progress from the public
// admin status read. It includes key-change work and failures; it never derives
// backlog membership from SQL or treats a missing phase as an empty backlog.
func WaitTopicReembedded(tb testing.TB, stateDir string) store.TopicAdminStatus {
	tb.Helper()
	return WaitTopicEmbeddingCounts(tb, stateDir, "Topic phase backlog and foreground work embedded", func(s store.TopicAdminStatus) bool {
		return s.ReembedPhase != nil && s.ReembedPhase.Awaiting == 0 && s.Pending == 0 && s.Failed == 0 && s.AwaitingReembed == 0
	})
}

// TopicVectorPartitions reads only chunk metadata in an existing database's
// read-only snapshot. An empty owner selects every partition; it returns no
// owner, key, value, cursor or vector bytes and creates nothing.
func TopicVectorPartitions(tb testing.TB, stateDir, owner string) []store.TopicVectorPartitionState {
	tb.Helper()
	return topicVectorSpace(tb, stateDir, owner).Partitions
}

// TopicVectorSlots reads one live Topic's physical vector slots in a single
// read-only snapshot. The Topic number is owner-local; no state is created or
// migrated, and only chunk and offset numbers are returned.
func TopicVectorSlots(tb testing.TB, stateDir, owner string, topicNumber int64, model string) []store.TopicVectorSlot {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), ProbeBackstopTimeout)
	defer cancel()
	slots, err := store.TestOnlyTopicVectorSlotsFromDir(ctx, stateDir, owner, topicNumber, model)
	if err != nil {
		tb.Fatalf("testkit.TopicVectorSlots: %v", err)
	}
	return slots
}

func topicVectorSpace(tb testing.TB, stateDir, owner string) store.TopicVectorSpaceState {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), topicStateReadTimeout)
	defer cancel()
	state, err := store.TestOnlyTopicVectorSpaceFromDir(ctx, stateDir, owner)
	if err != nil {
		tb.Fatalf("testkit.TopicVectorPartitions: %v", err)
	}
	return state
}

// TopicVectorSpaceOutstanding reports empty older chunks or an over-threshold
// partition, independently of row work or the KNN purge condition.
func TopicVectorSpaceOutstanding(tb testing.TB, stateDir, owner string) bool {
	tb.Helper()
	return topicVectorSpace(tb, stateDir, owner).Outstanding
}

// CheckTopicChunkBound checks SR-8.4's shared exact integer bound. Models named
// empty must have exactly one chunk and no valid vectors. Diagnostics identify
// partitions by position and model, never by owner text.
func CheckTopicChunkBound(partitions []store.TopicVectorPartitionState, emptyModels ...string) error {
	seen := make(map[string]bool)
	for i, p := range partitions {
		if !store.TopicPartitionWithinChunkBound(p.Chunks, p.ValidVectors) {
			return fmt.Errorf("partition %d model %q: chunks=%d slots=%d valid=%d exceed chunk bound", i, p.Model, p.Chunks, p.Slots, p.ValidVectors)
		}
		for _, model := range emptyModels {
			if p.Model == model {
				seen[model] = true
				if p.Chunks != 1 || p.ValidVectors != 0 {
					return fmt.Errorf("partition %d model %q: chunks=%d slots=%d valid=%d, emptied partition must keep one chunk", i, p.Model, p.Chunks, p.Slots, p.ValidVectors)
				}
			}
		}
	}
	for _, model := range emptyModels {
		if !seen[model] {
			return fmt.Errorf("empty model %q has no retained partition", model)
		}
	}
	return nil
}
