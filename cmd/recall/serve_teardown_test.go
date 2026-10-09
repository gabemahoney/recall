package main

// Serve's ordered runtime teardown (runtimeTeardown in serve.go, b.6d6).
// Scope: run cancels the run context, waits for every tracked writer (a
// goroutine outside the runtime that writes into the store: the Slack
// tail and the upgrade engine) until its bound is done, and only then
// closes the runtime, once. Pinned here:
//
//   - a writer that unwinds after the cancel makes its last store write
//     before the store closes, and run waits no longer than that;
//   - a writer wedged past the bound is left behind: the store closes
//     anyway at the bound, and run reports that not every writer stopped;
//   - a writer that had already returned counts as stopped even when the
//     bound is already done;
//   - a writer serve never started (a nil channel) is not waited for;
//   - the writers left behind at the bound are named in one stderr line,
//     in the order they were tracked; no line is written when every
//     writer stopped, or when the teardown has no stderr;
//   - a second run (serve's deferred call after an exit tore down) neither
//     waits, writes the line nor closes again, and returns the first
//     run's result.
//
// # Waiting
//
// The order of goroutines is what is under test, and a writer's unwind
// exposes no signal the test could wait on without changing that order.
// Each case therefore runs in a testing/synctest bubble. A writer's unwind
// takes bubble time, which passes only while every goroutine in the
// bubble is blocked, so a close that does not wait for the writer always
// lands before the writer's last write. No step depends on host load or
// the wall clock, and the elapsed times asserted are bubble time.
//
// # Out of scope
//
//   - Serve's wiring of the upgrade engine: that an exit waits for the
//     engine, names it when the grace runs out and exits non-zero is
//     pinned end to end for the SIGTERM exit (every Phase 1 / Phase 2 exit
//     runs the same teardown call) by
//     TestUpgrade_SIGTERMMidBatch_ServeWaitsForEngineWithinGrace in
//     test/acceptance/upgrade_resume_test.go. The signal and forced exits
//     without an engine are pinned by
//     test/acceptance/serve_lifecycle_test.go, and an early return's
//     cancel-before-close by serve_startup_failure_test.go.
//   - Not covered anywhere: serve's wiring of the Slack tail into the
//     teardown, and the order in which startSlackTail's done channel
//     closes (only after Tail.Run, its dispatch consumer and any
//     gap-repair pass have returned). Both need a running tail, which
//     dials Slack's Socket Mode; no test may do that, and the fake Slack
//     serves only the Web API. GapRepairer.Wait, which that order relies
//     on, is pinned in internal/ingest/slack/gaprepair_test.go.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

const (
	// teardownWriterUnwind is how long (bubble time) an unwinding writer
	// takes, after the run context is cancelled, to make its last store
	// write and return.
	teardownWriterUnwind = time.Second
	// teardownGrace is the bound a case gives run, far beyond the unwind.
	teardownGrace = 30 * time.Second
	// teardownReturnedWriters is how many already-returned writers the
	// spent-bound case tracks. Waiting on a returned writer and a done
	// bound together picks between them at random, so a run that did not
	// check each writer on its own first would report one of these left
	// behind with probability 1 - 2^-32.
	teardownReturnedWriters = 32
)

// errTeardownClose is the error the stand-in runtime's Close returns.
var errTeardownClose = errors.New("stand-in runtime close error")

// teardownWriter is how a tracked writer behaves at teardown.
type teardownWriter int

const (
	// writerUnwinds stops on the run context's cancel, but only after
	// teardownWriterUnwind, with one last store write on the way out: a
	// Slack tail mid-dispatch, or the upgrade engine mid-batch.
	writerUnwinds teardownWriter = iota
	// writerWedged ignores the cancel; it returns only when the case ends.
	writerWedged
	// writerReturned had already returned when the teardown began.
	writerReturned
	// writerNeverStarted was never started: its stopped channel is nil
	// (no Slack tail configured, or not an upgrade boot).
	writerNeverStarted
)

// teardownStore stands in for the runtime and its store: the close func
// closes it, and a writer's write records whether it came after the close.
type teardownStore struct {
	mu    sync.Mutex
	state teardownStoreState
}

// teardownStoreState is what a case reads back from teardownStore.
type teardownStoreState struct {
	closes           int
	closed           bool
	cancelledAtClose bool // the run context was cancelled when the store closed
	lateWrites       int  // writes after the store closed
}

// closer returns the runtime close func run calls.
func (s *teardownStore) closer(runCtx context.Context) func() error {
	return func() error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.state.closes++
		s.state.closed = true
		s.state.cancelledAtClose = runCtx.Err() != nil
		return errTeardownClose
	}
}

func (s *teardownStore) write() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state.closed {
		s.state.lateWrites++
	}
}

func (s *teardownStore) snapshot() teardownStoreState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

// startTeardownWriter starts a writer of kind w and returns its stopped
// channel, as serve hands the tail's and the upgrade engine's to track. A
// wedged writer returns once release closes.
func startTeardownWriter(runCtx context.Context, w teardownWriter, store *teardownStore, release <-chan struct{}) <-chan struct{} {
	if w == writerNeverStarted {
		return nil
	}
	stopped := make(chan struct{})
	switch w {
	case writerReturned:
		close(stopped)
	case writerWedged:
		go func() {
			defer close(stopped)
			<-release
		}()
	default: // writerUnwinds
		go func() {
			defer close(stopped)
			<-runCtx.Done()
			time.Sleep(teardownWriterUnwind)
			store.write()
		}()
	}
	return stopped
}

// TestRuntimeTeardownClosesStoreOnlyAfterWritersStop pins b.6d6: run
// cancels the run context, waits for the tracked writers within its bound,
// and only then closes the runtime, exactly once, passing Close's error
// through. Before the fix serve closed the runtime right after the cancel
// and only then waited for the Slack tail (never for the upgrade engine),
// so a writer still unwinding wrote into a closed store.
func TestRuntimeTeardownClosesStoreOnlyAfterWritersStop(t *testing.T) {
	cases := []struct {
		name    string
		writers []teardownWriter
		// boundSpent gives run a bound that is already done; otherwise
		// the bound is teardownGrace.
		boundSpent  bool
		wantStopped bool
		wantElapsed time.Duration // bubble time run takes
	}{
		{
			name:        "tail and upgrade engine unwinding after the cancel: both last writes land before the store closes",
			writers:     []teardownWriter{writerUnwinds, writerUnwinds},
			wantStopped: true,
			wantElapsed: teardownWriterUnwind,
		},
		{
			name:        "a writer wedged past the grace: the store closes at the grace anyway, reported not stopped",
			writers:     []teardownWriter{writerUnwinds, writerWedged},
			wantStopped: false,
			wantElapsed: teardownGrace,
		},
		{
			name:        "writers already returned with the grace already spent: reported stopped",
			writers:     slices.Repeat([]teardownWriter{writerReturned}, teardownReturnedWriters),
			boundSpent:  true,
			wantStopped: true,
		},
		{
			name:        "writers never started (nil channels) with the grace already spent: not waited for, reported stopped",
			writers:     []teardownWriter{writerNeverStarted, writerNeverStarted},
			boundSpent:  true,
			wantStopped: true,
		},
		{
			name:        "no writers: the store closes at once",
			wantStopped: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runCtx, cancelRun := context.WithCancel(context.Background())
				defer cancelRun()
				release := make(chan struct{})
				defer close(release)

				store := &teardownStore{}
				td := &runtimeTeardown{cancelRun: cancelRun, closeRuntime: store.closer(runCtx)}
				for _, w := range tc.writers {
					td.track(startTeardownWriter(runCtx, w, store, release))
				}

				bound, cancelBound := context.WithTimeout(context.Background(), teardownGrace)
				defer cancelBound()
				if tc.boundSpent {
					cancelBound()
				}
				start := time.Now()
				stopped, closeErr := td.run(bound)
				elapsed := time.Since(start)
				got := store.snapshot()

				if got.lateWrites != 0 {
					t.Errorf("%d writer(s) wrote into the store after it closed; want 0 (the runtime must close only after the writers stop)", got.lateWrites)
				}
				if got.closes != 1 {
					t.Errorf("runtime closed %d times; want 1", got.closes)
				}
				if !got.cancelledAtClose {
					t.Errorf("the runtime closed before the run context was cancelled")
				}
				if stopped != tc.wantStopped {
					t.Errorf("run reported stopped=%v; want %v", stopped, tc.wantStopped)
				}
				if !errors.Is(closeErr, errTeardownClose) {
					t.Errorf("run returned close error %v; want the runtime's Close error %v", closeErr, errTeardownClose)
				}
				if elapsed != tc.wantElapsed {
					t.Errorf("run took %s; want %s", elapsed, tc.wantElapsed)
				}
			})
		})
	}
}

// TestRuntimeTeardownNamesWritersLeftBehind pins the stderr line run
// writes when its bound runs out with writers still running: one line
// naming every writer left behind, and only those, joined with " and " in
// the order they were tracked. No line is written when every writer
// stopped in time or was never started. With no stderr nothing is
// written, and the runtime still closes.
func TestRuntimeTeardownNamesWritersLeftBehind(t *testing.T) {
	// trackedWriter is one writer a case tracks. An empty name tracks it
	// with track (unnamed) instead of trackNamed.
	type trackedWriter struct {
		name string
		kind teardownWriter
	}
	cases := []struct {
		name    string
		writers []trackedWriter
		// boundSpent gives run a bound that is already done; otherwise
		// the bound is teardownGrace.
		boundSpent bool
		noStderr   bool
		// wantNames is what the line names; empty means no line.
		wantNames   string
		wantStopped bool
	}{
		{
			name:      "the tail wedged, the upgrade engine unwinding: names the tail alone",
			writers:   []trackedWriter{{"Slack tail", writerWedged}, {"upgrade engine", writerUnwinds}},
			wantNames: "Slack tail",
		},
		{
			name:      "the tail already returned, the upgrade engine wedged: names the engine alone",
			writers:   []trackedWriter{{"Slack tail", writerReturned}, {"upgrade engine", writerWedged}},
			wantNames: "upgrade engine",
		},
		{
			name:      "both wedged: names both in the order tracked",
			writers:   []trackedWriter{{"Slack tail", writerWedged}, {"upgrade engine", writerWedged}},
			wantNames: "Slack tail and upgrade engine",
		},
		{
			name:      "both wedged, tracked the other way round: names both in that order",
			writers:   []trackedWriter{{"upgrade engine", writerWedged}, {"Slack tail", writerWedged}},
			wantNames: "upgrade engine and Slack tail",
		},
		{
			name:      "a wedged writer tracked unnamed: names it as a store writer",
			writers:   []trackedWriter{{"", writerWedged}},
			wantNames: unnamedStoreWriter,
		},
		{
			name:        "every writer stops within the grace: no line",
			writers:     []trackedWriter{{"Slack tail", writerUnwinds}, {"upgrade engine", writerReturned}},
			wantStopped: true,
		},
		{
			name:        "writers never started or already returned, the grace already spent: no line",
			writers:     []trackedWriter{{"Slack tail", writerNeverStarted}, {"upgrade engine", writerReturned}},
			boundSpent:  true,
			wantStopped: true,
		},
		{
			name:     "a writer wedged with no stderr: nothing written, the runtime still closes",
			writers:  []trackedWriter{{"upgrade engine", writerWedged}},
			noStderr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runCtx, cancelRun := context.WithCancel(context.Background())
				defer cancelRun()
				release := make(chan struct{})
				defer close(release)

				store := &teardownStore{}
				var stderr strings.Builder
				td := &runtimeTeardown{cancelRun: cancelRun, closeRuntime: store.closer(runCtx)}
				if !tc.noStderr {
					td.stderr = &stderr
				}
				for _, w := range tc.writers {
					stopped := startTeardownWriter(runCtx, w.kind, store, release)
					if w.name == "" {
						td.track(stopped)
					} else {
						td.trackNamed(w.name, stopped)
					}
				}

				bound, cancelBound := context.WithTimeout(context.Background(), teardownGrace)
				defer cancelBound()
				if tc.boundSpent {
					cancelBound()
				}
				stopped, _ := td.run(bound)

				want := ""
				if tc.wantNames != "" {
					want = fmt.Sprintf(leftBehindLine, tc.wantNames)
				}
				if got := stderr.String(); got != want {
					t.Errorf("stderr = %q; want %q", got, want)
				}
				if stopped != tc.wantStopped {
					t.Errorf("run reported stopped=%v; want %v", stopped, tc.wantStopped)
				}
				if got := store.snapshot(); got.closes != 1 {
					t.Errorf("runtime closed %d times; want 1", got.closes)
				}
			})
		})
	}
}

// TestRuntimeTeardownSecondRunIsNoOp pins the deferred teardown serve runs
// on its way out after a Phase 1 / Phase 2 exit has already torn down: it
// returns the first run's result at once, without waiting again for a
// writer the first run left behind, naming it on stderr again or closing
// the runtime a second time.
func TestRuntimeTeardownSecondRunIsNoOp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runCtx, cancelRun := context.WithCancel(context.Background())
		defer cancelRun()
		release := make(chan struct{})
		defer close(release)

		store := &teardownStore{}
		var stderr strings.Builder
		td := &runtimeTeardown{cancelRun: cancelRun, closeRuntime: store.closer(runCtx), stderr: &stderr}
		td.trackNamed("upgrade engine", startTeardownWriter(runCtx, writerWedged, store, release))

		first, cancelFirst := context.WithTimeout(context.Background(), teardownGrace)
		defer cancelFirst()
		if stopped, _ := td.run(first); stopped {
			t.Fatalf("test-setup: the first run reported the wedged writer stopped; want it left behind at the grace")
		}

		second, cancelSecond := context.WithTimeout(context.Background(), teardownGrace)
		defer cancelSecond()
		start := time.Now()
		stopped, closeErr := td.run(second)
		if elapsed := time.Since(start); elapsed != 0 {
			t.Errorf("the second run took %s; want no wait (the first run already left the wedged writer behind)", elapsed)
		}
		if stopped {
			t.Errorf("the second run reported stopped=true; want the first run's false")
		}
		if !errors.Is(closeErr, errTeardownClose) {
			t.Errorf("the second run returned close error %v; want the first run's %v", closeErr, errTeardownClose)
		}
		if got := store.snapshot(); got.closes != 1 {
			t.Errorf("runtime closed %d times over two runs; want 1", got.closes)
		}
		if got, want := stderr.String(), fmt.Sprintf(leftBehindLine, "upgrade engine"); got != want {
			t.Errorf("stderr over two runs = %q; want the first run's line alone, %q", got, want)
		}
	})
}
