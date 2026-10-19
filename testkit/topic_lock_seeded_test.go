//go:build release

package testkit

// Scope: b.9hn/b.a5m's full 7-owner, 175,000-value write-lock fixture with
// seeded vectors only. No serve, sidecar or embedder is started. Exercise the
// actual release SeedPass preparation and production purge, deletion, stale,
// phase-end and vector-space transactions through final quiescence. The real
// lock-hold clock is observed; only batch-spacing waits use a stepped clock.

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/topicwritecontrol"
	"github.com/gabemahoney/recall/test/perf/drainrun"
)

func TestTopicLockDataset_SeededFullScalePassesAndPurge(t *testing.T) {
	SetClosedSidecarEnv(t)
	d, diskSample := seededTopicLockDataset(t)
	opts, _ := d.Deployment(t)
	opts.Connectors.Write(t, d.StateDir)
	opts.Visibility.Write(t, d.StateDir)
	opts.TopicsConfig.Write(t, d.StateDir)
	WithConfigModel(t, d.StateDir, UpgradeFakeModelIDBeta)
	SeedTopicReleaseOwners(t, d.StateDir)
	// A stopped descriptor supplies fixture metadata only; Cmd remains nil.
	h := &ReleaseHarness{ServeHarness: &ServeHarness{StateDir: d.StateDir, Secrets: WriteSecretsFile(t, *opts.Secrets)}, TEIModelID: UpgradeFakeModelIDBeta}
	s, err := store.Open(d.StateDir)
	if err != nil {
		t.Fatal(err)
	}
	initial := s
	t.Cleanup(func() { _ = initial.Close() })
	RecordTopicTx(t, s)
	if err := s.RecordTopicModelAtNormalStart(d.Context, h.TEIModelID); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	var inlineBegan, inlineEnded time.Time
	d.WithStoppedStore(t, h, func(ctx context.Context, s *store.Store, dep core.Deployment) {
		for _, owner := range d.Plan.Owners {
			for _, topic := range owner.Topics {
				d.buildTopic(t, ctx, s, dep, h, owner.Owner, topic)
			}
			t.Logf("full-scale seeded owner topics=%d values=%d", len(owner.Topics), TopicPerfValuesPerOwner)
			diskSample()
		}
	})
	if got := TopicVectorCount(t, d.StateDir, h.TEIModelID); got != TopicPerfTotalValues {
		t.Fatalf("base current vectors=%d want=%d", got, TopicPerfTotalValues)
	}
	d.AssertNoBacklog(t)
	// Keep the full live base while a full owner's extra Topic is purged, as
	// in the release deletion/restore windows. No mutation is timed as setup.
	d.WithStoppedStore(t, h, func(ctx context.Context, s *store.Store, dep core.Deployment) {
		owner := d.Plan.Owners[0].Owner
		inlineKey := TopicReleaseKey(2 * TopicPerfTopicsPerOwner)
		values := TopicLockValuesOf(TopicLockEndDelete)
		d.seedLockTopic(t, ctx, s, owner, inlineKey, values, true)
		inlineBegan = time.Now()
		_, err := core.TopicRemove(ctx, s, CoreTopicRemoveRequest(core.DeclareCaller(owner), inlineKey, TopicAddBytes(values...)...), core.WithTopicDeployment(dep), core.WithTopicQueryLogging(false))
		inlineEnded = time.Now()
		if err != nil {
			t.Fatal(err)
		}
		key := TopicReleaseKey(2*TopicPerfTopicsPerOwner + 1)
		var backlog []string
		for _, topic := range d.Plan.Owners[0].Topics {
			backlog = append(backlog, topic.Values()...)
		}
		d.seedLockTopic(t, ctx, s, owner, key, backlog, true)
		d.deleteLockTopic(t, ctx, s, dep, owner, key)
	})
	diskSample()
	if got := TopicWindowPurgedValues(d.records, inlineBegan, inlineEnded); got != int64(len(TopicLockValuesOf(TopicLockEndDelete))) {
		t.Fatalf("inline physical purges=%d want=%d", got, len(TopicLockValuesOf(TopicLockEndDelete)))
	}
	clock := time.Now()
	open := func() (*store.Store, *TopicTxRecorder) {
		t.Helper()
		s, err := store.Open(d.StateDir)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = s.Close() })
		clock = clock.Add(time.Hour)
		s.SetClock(func() time.Time { return clock })
		s.SetTopicSleep(func(ctx context.Context, wait time.Duration) error {
			clock = clock.Add(wait)
			return ctx.Err()
		})
		return s, RecordTopicTx(t, s)
	}
	drainVectorSpace := func(t *testing.T, s *store.Store) {
		t.Helper()
		for {
			candidates, err := s.DiscoverTopicVectorSpace(d.Context)
			if err != nil {
				t.Fatal(err)
			}
			if len(candidates) == 0 {
				return
			}
			for _, candidate := range candidates {
				if candidate.Kind == store.TopicTxChunkDeletion {
					_, err = s.RunTopicChunkDeletion(d.Context, candidate)
				} else {
					_, err = s.RunTopicCompactionBatch(d.Context, candidate)
				}
				if err != nil {
					t.Fatal(err)
				}
				diskSample()
			}
		}
	}
	s, rec := open()
	var purgeValues, maxVectors int64
	for {
		work, found, err := s.FindTopicCleanup(d.Context)
		if err != nil {
			t.Fatal(err)
		}
		if !found {
			break
		}
		batch, err := s.RunTopicCleanupBatch(d.Context, work)
		if err != nil || batch.Rows <= 0 {
			t.Fatalf("full-scale purge stalled: %+v %v", batch, err)
		}
		if batch.Kind == store.TopicCleanupPurge {
			purgeValues += batch.Rows
			maxVectors = max(maxVectors, batch.Tx.VectorsRemoved)
		}
		diskSample()
	}
	drainVectorSpace(t, s)
	seededTopicLockHolds(t, "full-population-purge", rec.Records())
	if purgeValues != TopicPerfValuesPerOwner || maxVectors <= 0 || maxVectors >= store.TopicVectorCap {
		t.Errorf("purged=%d want=%d max-batch-vectors=%d must leave headroom below hard cap=%d", purgeValues, TopicPerfValuesPerOwner, maxVectors, store.TopicVectorCap)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	for _, mode := range []struct {
		name            string
		phaseEnd, stale bool
	}{{"deletion", false, false}, {"phase-end-deletion", true, false}, {"stale", false, true}} {
		t.Run(mode.name, func(t *testing.T) {
			d.SeedPass(t, h, mode.phaseEnd, mode.stale)
			diskSample()
			if d.PassStartVectors != 2*TopicPerfTotalValues || TopicVectorCount(t, d.StateDir, "") != 0 {
				t.Fatalf("pass vectors=%d want=%d; empty model must remain a literal filter", d.PassStartVectors, 2*TopicPerfTotalValues)
			}
			s, rec := open()
			defer s.Close()
			if mode.phaseEnd {
				if batch, err := s.RunTopicVectorDeletionBatch(d.Context); err != nil || batch.DidWork {
					t.Fatalf("deletion ran before phase end: %+v %v", batch, err)
				}
				check, err := s.CheckTopicReembedPhase(d.Context)
				if err != nil || !check.InPhase || !check.Holds {
					t.Fatalf("phase-end check=%+v %v", check, err)
				}
				if ended, err := s.EndTopicReembedPhase(d.Context, check.PhaseNumber); err != nil || !ended {
					t.Fatalf("phase ended=%t %v", ended, err)
				}
			}
			run := s.RunTopicVectorDeletionBatch
			if mode.stale {
				run = s.RunTopicStaleVectorBatch
			}
			var removed, covered int64
			for {
				batch, err := run(d.Context)
				if err != nil || !batch.DidWork {
					t.Fatalf("pass stalled: %+v %v", batch, err)
				}
				removed += batch.VectorsRemoved
				covered += batch.RowsCovered
				diskSample()
				if batch.Ended {
					break
				}
			}
			wantCovered := int64(TopicPerfTotalValues)
			if mode.stale {
				wantCovered *= 2
			}
			if removed != TopicPerfTotalValues || covered != wantCovered {
				t.Fatalf("removed=%d covered=%d want=%d/%d", removed, covered, TopicPerfTotalValues, wantCovered)
			}
			state := WaitTopicPassesDone(t, d.StateDir)
			if state.Phase != store.TopicPhaseSteady || state.DeletionPassProgress != nil || state.StalePassProgress != nil {
				t.Fatalf("pass did not reach steady/reset state: %+v", state)
			}
			if got := TopicVectorCount(t, d.StateDir, h.TEIModelID); got != TopicPerfTotalValues {
				t.Fatalf("pass damaged live current vectors: %d", got)
			}
			t.Logf("full-scale phase=%s start-vectors=%d removed=%d covered=%d current-vectors=%d", mode.name, d.PassStartVectors, removed, covered, TopicPerfTotalValues)
			// Return obsolete blob pages to SQLite before the next full seed.
			// Retaining every historical generation is not needed to exercise
			// any pass, and production maintenance reclaims these same chunks.
			drainVectorSpace(t, s)
			seededTopicLockHolds(t, mode.name, rec.Records())
		})
	}
	// Drain the stale pass's retained non-live values and all physical vector
	// maintenance. Discovery must then remain quiescent on a second read.
	s, rec = open()
	defer s.Close()
	for {
		work, found, err := s.FindTopicCleanup(d.Context)
		if err != nil {
			t.Fatal(err)
		}
		if !found {
			break
		}
		if batch, err := s.RunTopicCleanupBatch(d.Context, work); err != nil || batch.Rows <= 0 {
			t.Fatalf("final cleanup stalled: %+v %v", batch, err)
		}
		diskSample()
	}
	drainVectorSpace(t, s)
	if work, found, err := s.FindTopicCleanup(d.Context); err != nil || found {
		t.Fatalf("not quiescent: %+v found=%t %v", work, found, err)
	}
	for _, owner := range d.Plan.Owners {
		for _, partition := range TopicVectorPartitions(t, d.StateDir, owner.Owner) {
			if !store.TopicPartitionWithinChunkBound(partition.Chunks, partition.ValidVectors) {
				t.Fatalf("final partition exceeds chunk bound: %+v", partition)
			}
		}
	}
	final, err := d.FinalState(d.Context)
	t.Logf("full-scale final state embedding=%+v counts=%+v stages=%d lease=%t row-work=%t vector-work=%t missing-vectors=%d result=%v", final.Embedding, final.Counts, final.Stages, final.Lease, final.RowWork, final.VectorWork, final.MissingVectors, err)
	if err != nil {
		t.Error(err)
	}
	owners, err := s.ReadTopicOwners(d.Context, store.TopicOwnersQuery{Limit: int64(len(d.Plan.Owners) + 1)})
	if err != nil {
		t.Fatal(err)
	}
	var liveValues int64
	for _, owner := range owners.Owners {
		liveValues += owner.Usage.ValuesUsed
		if owner.Usage.TopicsUsed != TopicPerfTopicsPerOwner || owner.Usage.ValuesUsed != TopicPerfValuesPerOwner {
			t.Errorf("final owner population topics=%d values=%d want=%d/%d", owner.Usage.TopicsUsed, owner.Usage.ValuesUsed, TopicPerfTopicsPerOwner, TopicPerfValuesPerOwner)
		}
	}
	currentVectors := TopicVectorCount(t, d.StateDir, h.TEIModelID)
	if owners.More || len(owners.Owners) != len(d.Plan.Owners) || liveValues != TopicPerfTotalValues || currentVectors != TopicPerfTotalValues || final.Embedding.CurrentModel != h.TEIModelID {
		t.Errorf("final population owners=%d more=%t values=%d current-vectors=%d model=%q want=%d/%d/%d/%q", len(owners.Owners), owners.More, liveValues, currentVectors, final.Embedding.CurrentModel, len(d.Plan.Owners), TopicPerfTotalValues, TopicPerfTotalValues, h.TEIModelID)
	}
	CheckTopicConsistency(t, d.StateDir)
	seededTopicLockHolds(t, "final-quiescence", rec.Records())
	t.Logf("full-scale final quiescence owners=%d values=%d current-vectors=%d phase=%s models=%d deletion-pass=%v stale-pass=%v stages=%d lease=%t", len(owners.Owners), liveValues, currentVectors, final.Embedding.Phase, len(final.Embedding.ModelList), final.Embedding.DeletionPassProgress, final.Embedding.StalePassProgress, final.Stages, final.Lease)
}

// The seeded run reclaims obsolete vector chunks after each pass, making their
// blob pages reusable for the next seed. Reserve three full vector generations
// (current, active pass and a full generation of fragmentation/headroom), plus
// the extra full-owner purge and inline Topic.
// Two complete datasets cover the 350k value population and its recorded
// vectors; one further vector generation and the extra purge values cover
// unreclaimed vec0 pages. The existing per-value metadata estimate and 512 MiB
// WAL/log allowance are retained. Four churn rounds and the many independent
// foreground fixtures of the real-model release gate are absent here.
const seededTopicLockProjection = 2*TopicPerfDatasetBytes +
	(TopicPerfTotalValues+TopicPerfValuesPerOwner+TopicLockEndValues)*(store.EmbeddingDim*4+512) +
	512*1024*1024

func seededTopicLockDataset(t *testing.T) (*TopicLockDataset, func()) {
	t.Helper()
	t.Setenv(topicwritecontrol.EnvVar, "")
	t.Setenv(store.TopicTxLogEnvVar, "")
	policy := os.Getenv("RECALL_TOPIC_SEEDED_DISK_POLICY")
	if policy != "" && policy != "scheduler-reservation" {
		t.Fatalf("unknown seeded disk policy %q", policy)
	}
	scheduler := policy == "scheduler-reservation"
	if !scheduler {
		policy = "host-watchdog"
	}
	usage, err := drainrun.StatfsUsage(os.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	projected := 100 * float64(usage.Total-usage.Free+seededTopicLockProjection) / float64(usage.Total)
	t.Logf("seeded disk preflight policy=%s path=%s total=%s free=%s projection=%s floor=%s projected-use=%.2f%% watchdog-alert=%.2f%%", policy, os.TempDir(), gib(usage.Total), gib(usage.Free), gib(seededTopicLockProjection), gib(drainrun.FloorBytes), projected, drainrun.WatchdogPercent)
	if err := seededTopicLockDiskCheck(usage, 0, scheduler, true); err != nil {
		t.Fatalf("seeded disk preflight: %v", err)
	}
	if scheduler && projected > drainrun.WatchdogPercent {
		t.Log("seeded scheduler watchdog alert: shared Docker filesystem utilization exceeds host alert level; enforcing full owned-byte reservation and free-space floor")
	}
	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), TopicLockFixtureTimeout)
	t.Cleanup(cancel)
	d := &TopicLockDataset{TopicPerfDataset: &TopicPerfDataset{Dir: dir, ownedDir: dir, StateDir: filepath.Join(dir, "state"), Context: ctx, cancel: cancel,
		Plan: PlanTopicPerf(TopicPerfSeed), BackgroundReadCeiling: TopicPerfValuesPerOwner, CleanupGate: filepath.Join(dir, "cleanup-released")}}
	if err := os.Mkdir(d.StateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	d.checkPlan(t)
	var peak uint64
	sample := func() {
		t.Helper()
		var allocated uint64
		err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
			if err != nil || entry.IsDir() {
				return err
			}
			info, err := entry.Info()
			if err != nil {
				return err
			}
			allocated += uint64(info.Sys().(*syscall.Stat_t).Blocks) * 512
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		peak = max(peak, allocated)
		usage, err := drainrun.StatfsUsage(dir)
		if err != nil {
			t.Fatal(err)
		}
		used := 100 * float64(usage.Total-usage.Free) / float64(usage.Total)
		if err := seededTopicLockDiskCheck(usage, allocated, scheduler, false); err != nil {
			t.Fatalf("seeded disk protection: %v; peak=%s projection=%s free=%s floor=%s actual-use=%.2f%% watchdog-alert=%.2f%%", err, gib(peak), gib(seededTopicLockProjection), gib(usage.Free), gib(drainrun.FloorBytes), used, drainrun.WatchdogPercent)
		}
	}
	t.Cleanup(func() {
		t.Logf("seeded owned-disk peak=%s (%d bytes) projection=%s", gib(peak), peak, gib(seededTopicLockProjection))
	})
	return d, sample
}

// The scheduler opt-in is confined to this seeded regression. Requirement B
// requires the free-space floor; drainrun's 70% threshold is an alert (see
// preflight.go and operator/setup.md). A scheduler's global Docker-image use
// is outside this test's owned allocation, so reserve all remaining projected
// bytes above the floor instead. The real-model and default local gates retain
// their strict watchdog check, and no mode may exceed the owned projection.
func seededTopicLockDiskCheck(usage drainrun.DiskStats, allocated uint64, scheduler, preflight bool) error {
	if allocated > seededTopicLockProjection {
		return fmt.Errorf("owned allocation %d exceeds projection %d", allocated, seededTopicLockProjection)
	}
	required := drainrun.FloorBytes + seededTopicLockProjection - allocated
	if usage.Free < required {
		return fmt.Errorf("free %d below floor plus remaining reservation %d", usage.Free, required)
	}
	if !scheduler && usage.Total > 0 && usage.Total >= usage.Free {
		used := usage.Total - usage.Free
		if preflight {
			used += seededTopicLockProjection
		}
		if percent := 100 * float64(used) / float64(usage.Total); percent > drainrun.WatchdogPercent {
			return fmt.Errorf("host disk use %.2f%% exceeds watchdog %.2f%%", percent, drainrun.WatchdogPercent)
		}
	}
	return nil
}

func TestTopicLockDataset_SeededSchedulerDiskReservation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		free, used uint64
		scheduler  bool
		ok         bool
	}{
		{"host refuses projected watchdog overflow", 34 * drainrun.GB, 0, false, false},
		{"scheduler reserves full footprint above floor", 34 * drainrun.GB, 0, true, true},
		{"scheduler refuses missing initial reservation", drainrun.FloorBytes + seededTopicLockProjection - 1, 0, true, false},
		{"scheduler retains unspent reservation", drainrun.FloorBytes + seededTopicLockProjection - drainrun.GB, drainrun.GB, true, true},
		{"scheduler refuses floor breach", drainrun.FloorBytes - 1, seededTopicLockProjection, true, false},
		{"scheduler refuses projection breach", 34 * drainrun.GB, seededTopicLockProjection + 1, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := seededTopicLockDiskCheck(drainrun.DiskStats{Total: 100 * drainrun.GB, Free: tc.free}, tc.used, tc.scheduler, tc.used == 0)
			if (err == nil) != tc.ok {
				t.Fatalf("accepted=%t want=%t: %v", err == nil, tc.ok, err)
			}
		})
	}
}

func seededTopicLockHolds(t *testing.T, phase string, recs []store.TopicTxStats) {
	t.Helper()
	if err := CheckTopicTxAll(recs); err != nil {
		t.Errorf("seeded transaction checks phase=%s: %v", phase, err)
	}
	byKind := map[store.TopicTxKind][]time.Duration{}
	for _, rec := range recs {
		if rec.Committed && rec.LockHold > 0 {
			byKind[rec.Kind] = append(byKind[rec.Kind], rec.LockHold)
		}
	}
	for kind, holds := range byKind {
		var longest time.Duration
		for _, hold := range holds {
			longest = max(longest, hold)
		}
		t.Logf("seeded write-lock phase=%s kind=%s transactions=%d max=%s margin=%s limit=%s timing=actual-lock-acquire-through-end spacing=stepped", phase, kind, len(holds), longest, store.TopicHoldLimit-longest, store.TopicHoldLimit)
	}
}
