package testkit

// The staged-add test seams (SR-17.3, part; SR-17.4, part): what a test
// needs to hold a staged add before its publish, observe it held, move the
// store's clock under it and release it.
//
//   - The pause seam (core.TopicPauseBeforePublishEnvVar): SetTopicPause
//     names a file in the test's temporary directory, sets the variable for
//     this process and releases the hold at cleanup; ReleaseTopicPause
//     creates the file. TopicPauseEnv gives a subprocess's environment
//     entries, with a short lease period beside it.
//   - WaitTopicStageHeld polls, under a wall-clock deadline, until a stage
//     is in staging and its staging batches are all recorded, so the call is
//     at (or one step from) the gate; it fails the test with what it last
//     saw. The batch count comes from a transaction record or log file
//     (TopicTxLogSource).
//   - TopicOffsetClock is a store clock that follows the wall clock plus an
//     offset a test steps. It keeps moving, which a staged call's spacing
//     retries need (a store's sleep seam is reachable only from package
//     store's own tests), and a step moves a lease's expiry judgement
//     without waiting for it.
//
// No helper sleeps for a fixed time: every wait polls and has a deadline.
// The pause seam is a process environment variable, so a test that sets it
// cannot run in parallel.

import (
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/store"
)

const (
	// TopicPauseWaitDeadline bounds every wait in this file's helpers.
	TopicPauseWaitDeadline = 30 * time.Second
	// topicPausePoll is how often a wait re-reads what it waits on.
	topicPausePoll = 10 * time.Millisecond
)

// TopicPauseFile names a pause file under the test's temporary directory.
// The file does not exist: the hold lasts until ReleaseTopicPause.
func TopicPauseFile(tb testing.TB) string {
	tb.Helper()
	return filepath.Join(tb.TempDir(), "pause-before-publish")
}

// ReleaseTopicPause releases the hold named by path by creating the file.
// Creating it twice is harmless.
func ReleaseTopicPause(tb testing.TB, path string) {
	tb.Helper()
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		tb.Fatalf("testkit.ReleaseTopicPause: %v", err)
	}
}

// SetTopicPause arms the pause seam for this process: a fresh pause file,
// named in the seam's variable for the test, and released at cleanup so a
// call a failed test left held can finish. It returns the file's path. The
// test cannot run in parallel (t.Setenv).
func SetTopicPause(tb testing.TB) string {
	tb.Helper()
	path := TopicPauseFile(tb)
	tb.Setenv(core.TopicPauseBeforePublishEnvVar, path)
	tb.Cleanup(func() { _ = os.WriteFile(path, nil, 0o600) })
	return path
}

// TopicPauseEnv is the environment entries ("NAME=value") a subprocess
// needs to hold its staged adds before publish until path exists, with the
// lease period set to period (whole milliseconds, from
// TopicStoreLeaseTTLValue) so the subprocess's lease expires quickly. A zero
// period leaves the lease period at its default.
func TopicPauseEnv(path string, period time.Duration) []string {
	env := []string{core.TopicPauseBeforePublishEnvVar + "=" + path}
	if period > 0 {
		env = append(env, store.TopicLeaseTTLEnvVar+"="+TopicStoreLeaseTTLValue(period))
	}
	return env
}

// TopicTxLogSource reads the transaction log file at path (from
// LogTopicTxToFile) as a WaitTopicStageHeld record source: what the file
// holds so far, nothing when it does not exist yet.
func TopicTxLogSource(path string) func() []store.TopicTxStats {
	return func() []store.TopicTxStats {
		recs, err := ReadTopicTxLog(path)
		if err != nil {
			return nil
		}
		return recs
	}
}

// WaitTopicStageHeld waits, up to TopicPauseWaitDeadline of wall-clock time,
// until stateDir's database has a stage in staging and records() holds at
// least batches committed staging batches (TopicTxStaging). A nil records
// waits for the stage alone. It fails tb, saying what it last saw, on the
// deadline.
func WaitTopicStageHeld(tb testing.TB, stateDir string, batches int, records func() []store.TopicTxStats) {
	tb.Helper()
	deadline := time.Now().Add(TopicPauseWaitDeadline)
	var staged bool
	var seen int
	for {
		staged = TopicStagedWrite(tb, stateDir)
		seen = 0
		if records != nil {
			for _, rec := range records() {
				if rec.Kind == store.TopicTxStaging && rec.Committed {
					seen++
				}
			}
		}
		if staged && (records == nil || seen >= batches) {
			return
		}
		if time.Now().After(deadline) {
			tb.Fatalf("testkit.WaitTopicStageHeld: after %s, a stage in staging: %v, staging batches committed: %d of %d",
				TopicPauseWaitDeadline, staged, seen, batches)
		}
		time.Sleep(topicPausePoll)
	}
}

// WaitTopicCondition polls cond every few milliseconds until it holds, up to
// TopicPauseWaitDeadline of wall-clock time; cond returns whether it holds
// and, if not, what it saw, which the failure names (what).
func WaitTopicCondition(tb testing.TB, what string, cond func() (bool, string)) {
	tb.Helper()
	waitTopicCondition(tb, what, TopicPauseWaitDeadline, cond)
}

func waitTopicCondition(tb testing.TB, what string, timeout time.Duration, cond func() (bool, string)) {
	tb.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ok, saw := cond()
		if ok {
			return
		}
		if time.Now().After(deadline) {
			tb.Fatalf("testkit.WaitTopicCondition: after %s, %s did not hold; last saw %s", timeout, what, saw)
		}
		time.Sleep(topicPausePoll)
	}
}

// TopicOffsetClock is a store clock that reads the wall clock plus an offset
// a test steps. Safe for concurrent use: install it on a store once, before
// any write (store.Store.SetClock), then Step it from the test.
type TopicOffsetClock struct {
	offset atomic.Int64 // nanoseconds
}

// Clock is the store's time source.
func (c *TopicOffsetClock) Clock() store.Clock {
	return func() time.Time { return time.Now().Add(time.Duration(c.offset.Load())) }
}

// Now is the clock's current time.
func (c *TopicOffsetClock) Now() time.Time { return c.Clock()() }

// Step moves the clock by d (negative to step it back).
func (c *TopicOffsetClock) Step(d time.Duration) { c.offset.Add(int64(d)) }

// String names the offset, for a failure message.
func (c *TopicOffsetClock) String() string {
	return fmt.Sprintf("wall clock %+v", time.Duration(c.offset.Load()))
}
