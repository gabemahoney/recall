package testkit

// Named populations, retry goldens and the approved real-time performance
// allowance for the Topic embedding store tests.

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/embed/fake"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/internal/worker"
)

// TopicEmbedPerformanceBound is the User-required performance regression's
// generous CI allowance (normally under one second). This explicit exception
// measures the real selection, never a fake Clock or fixture construction.
const TopicEmbedPerformanceBound = 10 * time.Second

const (
	TopicEmbedSmallPopulation = 8
	TopicEmbedSingle          = 1
	TopicEmbedPrefix          = 1001
	TopicEmbedMixedBatch      = 32
	// Three independently staged owners exceed the unchanged two-Topic
	// bookkeeping ceiling if an outcome batch abandons them together.
	TopicEmbedLeaseOwners = 3
	// A small served backfill stays observable alongside multiple Topic
	// batches without a large corpus or a production retry wait.
	TopicServedEmbedDelay = 15 * time.Millisecond
)

// TopicEmbedRetryMinutes is the independently specified durable retry ladder.
var TopicEmbedRetryMinutes = []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 16 * time.Minute, 30 * time.Minute, 30 * time.Minute}

const (
	// TopicServedBatchSpacing stays above the pinned SQLite busy handler's
	// 100 ms maximum re-poll, so competing writers can try between batches.
	TopicServedBatchSpacing = 101 * time.Millisecond
	// TopicSetupBatchSpacing is only for serial, in-process setup with no
	// competing writer, never a served contention or fairness measurement.
	TopicSetupBatchSpacing = 25 * time.Millisecond
	TopicShortRetryInitial = time.Second
	TopicShortReembedCheck = 100 * time.Millisecond
)

// TopicBatchSpacingEnv opts a launched process into the supplied test spacing.
// Use TopicServedBatchSpacing when writers compete; keep production timing for
// release and fairness checks. HermeticRecallEnv strips inherited overrides.
func TopicBatchSpacingEnv(interval time.Duration) string {
	return fmt.Sprintf("%s=%d", store.TopicBatchSpacingEnvVar, interval.Milliseconds())
}

// TopicRetryInitialEnv shortens newly scheduled failed retries, not already
// persisted due times. A test of pre-attempt state must hold the attempt:
// another refusal can itself satisfy phase completion.
func TopicRetryInitialEnv(interval time.Duration) string {
	return fmt.Sprintf("%s=%d", store.TopicRetryInitialEnvVar, interval.Milliseconds())
}

// TopicReembedCheckEnv shortens the independent checker's interval in a child.
func TopicReembedCheckEnv(interval time.Duration) string {
	return fmt.Sprintf("%s=%d", worker.TopicReembedCheckEnvVar, interval.Milliseconds())
}

// TopicEmbedPause holds the fake's existing pause controls: one successful
// call primes it, and subsequent calls wait until Release creates the file.
// It changes no process-wide environment and is safe in parallel tests.
type TopicEmbedPause struct {
	Env             []string
	paused, release string
}

// NewTopicEmbedPause creates test-owned pause files and releases at cleanup.
func NewTopicEmbedPause(tb testing.TB) *TopicEmbedPause {
	tb.Helper()
	dir := tb.TempDir()
	p := &TopicEmbedPause{paused: filepath.Join(dir, fake.EnvFakePausedFile), release: filepath.Join(dir, fake.EnvFakeUnblockFile)}
	p.Env = []string{fmt.Sprintf("%s=%d", fake.EnvFakePauseAfterN, TopicEmbedSingle), fake.EnvFakePausedFile + "=" + p.paused, fake.EnvFakeUnblockFile + "=" + p.release}
	tb.Cleanup(func() { _ = os.WriteFile(p.release, nil, 0o600) })
	return p
}

// Wait observes the fake's own paused signal, under the Topic wait deadline.
func (p *TopicEmbedPause) Wait(tb testing.TB) {
	tb.Helper()
	WaitTopicCondition(tb, "embed call held by fake pause", func() (bool, string) { _, err := os.Stat(p.paused); return err == nil, fmt.Sprint(err) })
}

// Release lets the paused call and every subsequent embed call proceed.
func (p *TopicEmbedPause) Release(tb testing.TB) {
	tb.Helper()
	if err := os.WriteFile(p.release, nil, 0o600); err != nil {
		tb.Fatal(err)
	}
}

// A single successful backlog batch leaves another to hold across a restart.
const TopicUpgradeServedBacklog = GateTopicWorkInputs + TopicEmbedSingle
const TopicUpgradeFailedWait = 3 * time.Minute
const TopicUpgradePollInterval = 25 * time.Millisecond

// TopicUpgradeServedValues names the small whole-phase acceptance population.
func TopicUpgradeServedValues() []string {
	return TopicItemStrings(TopicStoreBulkValues(TopicUpgradeServedBacklog))
}
