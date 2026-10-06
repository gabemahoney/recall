//go:build release

package acceptance

// Scope: the visibility-overhead target (SR-20, Epic 13 AC 6), release
// tier. In each query mode (browse, lexical, semantic, hybrid), an
// accepted caller's p95 in enforced mode is at most
// testkit.VisibilityOverheadMaxRatio (1.2) times the open-mode p95 on
// the same corpus: at least 50,000 messages in at least 50
// conversations, the caller a member of 10.
//
// The measurement is testkit.MeasureVisibilityOverhead at its defaults:
// the seeded connector corpus (test/perf/backlog, testkit.VisibilityPerfSeed)
// with synthetic vectors at the live model's dimension, generated into a
// test-owned directory; both arms timed in process at core.QueryPage
// over one store handle, the open arm under the explicit open decision
// and the enforced arm through the caller gate of the resolved
// deployment; only the query texts are embedded live, once each, through
// RECALL_TEI_ENDPOINT. The test logs both p95s and the ratio of every
// mode, and the whole summary, for the ticket, and fails on any mode
// over the bound. Every mode is measured and logged before the verdict,
// so one miss does not hide another mode's numbers.
//
// The corpus directory is created under this test's own t.TempDir()
// (removed by the testing package, pass or fail); the helper removes it
// by its exact path before it returns, and the test checks that nothing
// is left under the parent. A free-space shortfall (the 8 GB floor plus
// the projected test database, or the disk watchdog's 70%) creates
// nothing and fails the test as pending, naming the shortfall.
//
// Not here: the generator's membership, determinism and query-ready
// write (test/perf/backlog's untagged tests), and the restricted read
// results themselves (internal/core and internal/store visibility
// tests). Serial: a latency comparison must not share the machine with
// parallel tests of its own package.
//
// Runs only through `make release-validate`; the untagged suite never
// compiles this file.

import (
	"errors"
	"os"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// visibilityPerfMinMessages, visibilityPerfMinConversations and
// visibilityPerfCallerConversations are SR-20's corpus floor.
const (
	visibilityPerfMinMessages         = 50_000
	visibilityPerfMinConversations    = 50
	visibilityPerfCallerConversations = 10
)

// TestVisibilityOverheadPerf measures every mode's enforced and open
// p95 on the SR-20 corpus and fails when any ratio exceeds the bound.
func TestVisibilityOverheadPerf(t *testing.T) {
	parent := t.TempDir()
	res, err := testkit.MeasureVisibilityOverhead(t, testkit.VisibilityPerfOptions{Parent: parent})
	assertNoVisibilityPerfLeftovers(t, parent)
	if errors.Is(err, testkit.ErrVisibilityPerfPendingDisk) {
		t.Fatalf("SR-20 visibility overhead: pending, not measured: %v", err)
	}
	if err != nil {
		t.Fatalf("SR-20 visibility overhead: %v", err)
	}
	t.Logf("\n%s", res.Summary())

	c := res.Corpus
	if c.Messages < visibilityPerfMinMessages || c.Conversations < visibilityPerfMinConversations ||
		c.CallerConversations != visibilityPerfCallerConversations {
		t.Fatalf("corpus: %d messages in %d conversations, caller a member of %d; SR-20 needs at least %d in %d, caller in %d",
			c.Messages, c.Conversations, c.CallerConversations,
			visibilityPerfMinMessages, visibilityPerfMinConversations, visibilityPerfCallerConversations)
	}
	if _, err := os.Stat(c.StateDir); !os.IsNotExist(err) {
		t.Errorf("the corpus directory %s still exists after the measurement (stat err %v)", c.StateDir, err)
	}

	if len(res.Modes) != len(testkit.VisibilityPerfModes) {
		t.Fatalf("measured %d modes; want every one of %v", len(res.Modes), testkit.VisibilityPerfModes)
	}
	wantSamples := res.Queries * res.Rounds
	for i, m := range res.Modes {
		t.Logf("SR-20 %s: open p95 %s, enforced p95 %s, ratio %.3f (bound %.2f, %d samples per arm)",
			m.Mode, m.Open.P95, m.Enforced.P95, m.Ratio, testkit.VisibilityOverheadMaxRatio, m.Samples)
		if m.Mode != testkit.VisibilityPerfModes[i] {
			t.Errorf("mode %d is %s; want %s", i, m.Mode, testkit.VisibilityPerfModes[i])
		}
		if m.Samples != wantSamples || m.Samples == 0 || m.Open.P95 <= 0 || m.Enforced.P95 <= 0 {
			t.Errorf("%s: %d samples, open p95 %s, enforced p95 %s; want %d samples and positive p95s",
				m.Mode, m.Samples, m.Open.P95, m.Enforced.P95, wantSamples)
		}
		if m.OpenResults == 0 || m.EnforcedResults == 0 {
			t.Errorf("%s: %d open and %d enforced results; a timed arm returned nothing", m.Mode, m.OpenResults, m.EnforcedResults)
		}
		if m.Ratio > testkit.VisibilityOverheadMaxRatio {
			t.Errorf("SR-20 %s: enforced p95 %s is %.3f x the open p95 %s; the bound is %.2f",
				m.Mode, m.Enforced.P95, m.Ratio, m.Open.P95, testkit.VisibilityOverheadMaxRatio)
		}
	}
	if !t.Failed() && !res.WithinBound(testkit.VisibilityOverheadMaxRatio) {
		t.Errorf("WithinBound(%.2f) is false although no mode's ratio exceeds it", testkit.VisibilityOverheadMaxRatio)
	}
}

// assertNoVisibilityPerfLeftovers fails the test when the helper left
// anything under parent: it removes its corpus directory itself, pass or
// fail.
func assertNoVisibilityPerfLeftovers(t *testing.T, parent string) {
	t.Helper()
	entries, err := os.ReadDir(parent)
	if err != nil {
		t.Fatalf("read %s: %v", parent, err)
	}
	for _, e := range entries {
		t.Errorf("the measurement left %s under its parent directory", e.Name())
	}
}
