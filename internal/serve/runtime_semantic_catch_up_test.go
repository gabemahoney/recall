package serve_test

// Scope: semantic Catch-Up entry, scheduled end checks and Runtime-owned
// cancellation/join. Real stores exercise the record; synctest steps the
// existing timer clock. Queue consumption and gate priority retain their
// worker tests; the command tests cover the actual before-host call site.

import (
	"context"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gabemahoney/recall/internal/config"
	"github.com/gabemahoney/recall/internal/coretype"
	"github.com/gabemahoney/recall/internal/serve"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
	"github.com/gabemahoney/recall/testkit"
)

// Reads of sleeps happen only after synctest.Wait or joined Close.
type semanticCatchUpClock struct {
	worker.RealClock
	sleeps      []time.Duration
	afterCancel func()
}

func (c *semanticCatchUpClock) Sleep(ctx context.Context, d time.Duration) {
	c.sleeps = append(c.sleeps, d)
	c.RealClock.Sleep(ctx, d)
	if ctx.Err() != nil && c.afterCancel != nil {
		c.afterCancel()
	}
}

func semanticCatchUpSnapshot(t *testing.T, s *store.Store) store.SemanticCatchUpSnapshot {
	t.Helper()
	got, err := s.ReadSemanticCatchUp(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// A record-only Runtime avoids starting unrelated queue consumers in the
// synctest bubble. OpenRuntime/off-start coverage below uses testkit.OpenTopicRuntime instead.
func semanticCatchUpRuntime(t *testing.T, clock worker.Clock) (*serve.Runtime, *store.Store) {
	t.Helper()
	testkit.SetClosedSidecarEnv(t)
	s, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s.DB().SetMaxOpenConns(1)
	rt := &serve.Runtime{Store: s}
	serve.WithSemanticCatchUpClock(clock)(rt)
	t.Cleanup(func() {
		if err := rt.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := s.RecordSemanticOffStart(context.Background()); err != nil {
		t.Fatal(err)
	}
	return rt, s
}

func semanticCatchUpEnqueue(t *testing.T, s *store.Store) {
	t.Helper()
	// No consumer is started in these record tests. A deliberately invalid
	// payload would also expose an accidentally introduced queue consumer.
	if err := s.EnqueuePending(context.Background(), store.PendingWork{Kind: coretype.PendingEmbed, PayloadJSON: "not a payload"}); err != nil {
		t.Fatal(err)
	}
}

func semanticCatchUpComplete(t *testing.T, s *store.Store) {
	t.Helper()
	ctx := context.Background()
	row, ok, err := s.ClaimPending(ctx, coretype.PendingEmbed, nil)
	if err != nil || !ok {
		t.Fatalf("claim fixture: ok=%v err=%v", ok, err)
	}
	if err := s.CompletePending(ctx, row.ID); err != nil {
		t.Fatal(err)
	}
}

func TestRuntimeSemanticCatchUp_RecheckRetainsPositiveAndErrorsThenStopsAtZero(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := &semanticCatchUpClock{}
		rt, s := semanticCatchUpRuntime(t, clock)
		semanticCatchUpEnqueue(t, s)
		log := &lockedBuffer{}
		if err := rt.StartSemanticCatchUp(t.Context(), log); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		before := semanticCatchUpSnapshot(t, s)
		want := store.SemanticCatchUpRecord{CatchUp: true, WorkCap: 1, Total: 1}
		if before.Record != want || before.Remaining.MessageJobs != 1 {
			t.Fatalf("entry=%+v; want %+v with one remaining job", before, want)
		}
		step := func() {
			worker.RealClock{}.Sleep(t.Context(), worker.DefaultTopicCleanupPollInterval)
			synctest.Wait()
		}
		step()
		if got := semanticCatchUpSnapshot(t, s); got != before {
			t.Fatalf("positive recheck changed record/work: %+v; want %+v", got, before)
		}
		if !reflect.DeepEqual(clock.sleeps, []time.Duration{worker.DefaultTopicCleanupPollInterval, worker.DefaultTopicCleanupPollInterval}) {
			t.Fatalf("recheck waits=%v", clock.sleeps)
		}

		semanticCatchUpComplete(t, s)
		clear := testkit.InstallFault(t, s, testkit.FaultSpec{
			Table: "semantic_catch_up", Event: testkit.FaultEventUpdate, When: testkit.FaultAfter,
			Name: "semantic_catch_up_end_fault", Message: "private injected end failure",
		})
		step()
		step()
		if got := semanticCatchUpSnapshot(t, s); got.Record != before.Record || got.Remaining.Total() != 0 {
			t.Fatalf("failed zero write lost episode: %+v", got)
		}
		const failureLine = "recall serve: semantic Catch-Up: recheck failed, retrying\n"
		if got := log.String(); got != failureLine {
			t.Fatalf("failure streak log=%q; want one fixed diagnostic %q", got, failureLine)
		}
		clear()
		step()
		want.CatchUp = false
		if got := semanticCatchUpSnapshot(t, s); got.Record != want || got.Remaining.Total() != 0 {
			t.Fatalf("recovered zero recheck=%+v; want %+v", got, want)
		}
		// Holding the sole connection turns any unexpected further read into
		// an observable pool wait; advancing bubble time is not a quiet window.
		conn, err := s.DB().Conn(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		waits, sleeps := s.DB().Stats().WaitCount, len(clock.sleeps)
		step()
		if s.DB().Stats().WaitCount != waits || len(clock.sleeps) != sleeps {
			t.Fatal("finished episode kept polling")
		}
		// The reservation proved polling stopped; return it before pool drain.
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
		if err := rt.Close(); err != nil {
			t.Fatal(err)
		}
		if err := rt.Close(); err != nil {
			t.Fatal(err)
		}
		if err := s.DB().PingContext(t.Context()); err == nil {
			t.Fatal("Close left the store open")
		}
		if log.String() != failureLine {
			t.Fatal("late database access after joined shutdown")
		}
	})
}

func TestRuntimeSemanticCatchUp_FailedEntryAdmitsNoRecheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := &semanticCatchUpClock{}
		rt, s := semanticCatchUpRuntime(t, clock)
		semanticCatchUpEnqueue(t, s)
		if err := s.EnterSemanticCatchUp(t.Context()); err != nil {
			t.Fatal(err)
		}
		semanticCatchUpComplete(t, s)
		if err := s.RecordSemanticOffStart(t.Context()); err != nil {
			t.Fatal(err)
		}
		before := semanticCatchUpSnapshot(t, s)
		clear := testkit.InstallFault(t, s, testkit.FaultSpec{
			Table: "semantic_catch_up", Event: testkit.FaultEventInsert, When: testkit.FaultAfter,
			Name: "semantic_catch_up_entry_fault", Message: "injected entry failure",
		})
		if err := rt.StartSemanticCatchUp(t.Context(), nil); err == nil || !strings.Contains(err.Error(), "injected entry failure") {
			t.Fatalf("entry failure=%v", err)
		}
		synctest.Wait()
		// This is an active but empty episode: an early recheck would clear
		// it even though the failed entry left last_start_off set.
		if got := semanticCatchUpSnapshot(t, s); got != before || len(clock.sleeps) != 0 {
			t.Fatalf("failed entry admitted recheck: %+v, sleeps=%v", got, clock.sleeps)
		}
		clear()
		if err := rt.StartSemanticCatchUp(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := semanticCatchUpSnapshot(t, s); got.Record.CatchUp || got.Record.LastStartOff {
			t.Fatalf("retry did not commit inactive entry: %+v", got)
		}
		worker.RealClock{}.Sleep(t.Context(), worker.DefaultTopicCleanupPollInterval)
		synctest.Wait()
		if len(clock.sleeps) != 0 {
			t.Fatalf("already inactive entry started ongoing polling: %v", clock.sleeps)
		}
	})
}

func TestRuntimeSemanticCatchUp_CloseCancelsAndJoins(t *testing.T) {
	for _, inFlight := range []bool{false, true} {
		name := "pending clock wait"
		if inFlight {
			name = "in-flight database check"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clock := &semanticCatchUpClock{}
				rt, s := semanticCatchUpRuntime(t, clock)
				semanticCatchUpEnqueue(t, s)
				log := &lockedBuffer{}
				cancelled, release := make(chan struct{}), make(chan struct{})
				releaseClock := sync.OnceFunc(func() { close(release) })
				if !inFlight {
					clock.afterCancel = func() { close(cancelled); <-release }
					defer releaseClock()
				}
				runCtx, cancelRun := context.WithCancel(t.Context())
				defer cancelRun()
				if err := rt.StartSemanticCatchUp(runCtx, log); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				releaseConn := func() {}
				if inFlight {
					conn, err := s.DB().Conn(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					releaseConn = sync.OnceFunc(func() {
						if err := conn.Close(); err != nil {
							t.Errorf("release test connection: %v", err)
						}
					})
					defer releaseConn()
					waits := s.DB().Stats().WaitCount
					worker.RealClock{}.Sleep(t.Context(), worker.DefaultTopicCleanupPollInterval)
					synctest.Wait()
					if s.DB().Stats().WaitCount != waits+1 {
						t.Fatal("premise: recheck did not wait for the held database connection")
					}
				}
				done := make(chan struct{})
				var closeErr error
				go func() {
					defer close(done)
					closeErr = rt.Close()
				}()
				defer func() {
					// Unwind assertion failures without leaving a timer waiter in the bubble.
					cancelRun()
					releaseClock()
					releaseConn()
					<-done
				}()
				synctest.Wait()
				if !inFlight {
					select {
					case <-cancelled:
					default:
						t.Fatal("Close did not cancel the pending clock wait")
					}
					select {
					case <-done:
						t.Fatalf("Close returned before recheck joined: %v", closeErr)
					default:
					}
					if err := s.DB().PingContext(t.Context()); err != nil {
						t.Fatalf("store closed before recheck joined: %v", err)
					}
					releaseClock()
				} else {
					// Cancellation joins the queued recheck, but pool drain still needs
					// the connection this test reserved to force that queue wait.
					releaseConn()
				}
				select {
				case <-done:
					if closeErr != nil {
						t.Fatal(closeErr)
					}
				case <-time.After(waitBudget):
					t.Fatal("Close did not finish shutdown after the test-owned hold was released")
				}
				if err := rt.Close(); err != nil {
					t.Fatal(err)
				}
				if err := s.DB().PingContext(t.Context()); err == nil || log.String() != "" {
					t.Fatalf("shutdown: store ping=%v, log=%q", err, log.String())
				}
			})
		})
	}
}

func TestRuntimeSemanticCatchUp_OffOnPreservesAndExtends(t *testing.T) {
	t.Setenv(config.EmbedderEnvVar, rtcUnknownTier)
	dir := t.TempDir()
	testkit.SeedSemanticOffState(t, dir)
	s, err := store.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RecordSemanticOffStart(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := s.EnterSemanticCatchUp(t.Context()); err != nil {
		t.Fatal(err)
	}
	before := semanticCatchUpSnapshot(t, s)
	if !before.Record.CatchUp || before.Remaining.Total() == 0 {
		t.Fatal("premise: no active episode")
	}
	data := testkit.ReadTopicDataSnapshot(t, s)
	upgrade := testkit.ReadUpgradeStateRow(t, s.DB())
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	clock := &semanticCatchUpClock{}
	off, log, ctx := testkit.OpenTopicRuntime(t, dir, serve.WithWorkerStopTimeout(waitBudget), serve.WithSemanticSearch(false), serve.WithSemanticCatchUpClock(clock))
	want := before.Record
	want.LastStartOff = true
	if got := semanticCatchUpSnapshot(t, off.Store); got.Record != want {
		t.Fatalf("off open=%+v; want %+v", got, want)
	}
	if err := off.StartSemanticCatchUp(ctx, log); err != nil {
		t.Fatal(err)
	}
	semanticCatchUpEnqueue(t, off.Store)
	if off.SemanticSearchEnabled() {
		t.Fatal("Catch-Up changed the held off switch")
	}
	if got := semanticCatchUpSnapshot(t, off.Store); got.Record != want {
		t.Fatalf("off entry changed episode: %+v", got)
	}
	if err := off.Close(); err != nil {
		t.Fatal(err)
	}
	if len(clock.sleeps) != 0 {
		t.Fatal("off start admitted the end loop")
	}
	on, log, ctx := testkit.OpenTopicRuntime(t, dir, serve.WithWorkerStopTimeout(waitBudget))
	if err := on.StartSemanticCatchUp(ctx, log); err != nil {
		t.Fatal(err)
	}
	got := semanticCatchUpSnapshot(t, on.Store)
	want.LastStartOff = false
	want.WorkCap++
	want.Total++
	if got.Record != want || !on.SemanticSearchEnabled() {
		t.Fatalf("on entry=%+v; want %+v with the held switch on", got, want)
	}
	if row := testkit.ReadUpgradeStateRow(t, on.Store.DB()); row != upgrade {
		t.Fatalf("Catch-Up changed upgrade state: %+v; want %+v", row, upgrade)
	}
	if model, ok := testkit.ReadActiveModelIDFromDB(t, on.Store); !ok || model != testkit.UpgradeFakeModelIDAlpha {
		t.Fatalf("Catch-Up changed active model: %q, %v", model, ok)
	}
	if err := on.Close(); err != nil {
		t.Fatal(err)
	}
	s, err = store.OpenReadOnly(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if saved := semanticCatchUpSnapshot(t, s); saved.Record != want {
		t.Fatalf("shutdown lost active episode: %+v", saved)
	}
	if !reflect.DeepEqual(testkit.ReadTopicDataSnapshot(t, s), data) {
		t.Fatal("Catch-Up changed Topic data")
	}
}
