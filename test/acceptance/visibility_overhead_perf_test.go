//go:build release

package acceptance

// Scope: the visibility-overhead target, SR-20 as amended (Epic 13),
// Epic 13 AC 6, release tier. In each query mode (browse, lexical, semantic,
// hybrid), an accepted caller's p95 in enforced mode is at most
// max(1.2 x open p95, open p95 + 1 ms), the open-mode p95 measured on
// the same corpus: at least 50,000 messages in at least 50
// conversations, the caller a member of 10. The 1 ms allowance is the
// amendment: a sub-millisecond open browse cannot absorb the caller
// gate's and the restricted page's fixed cost within a pure ratio.
// testkit names the bound (VisibilityOverheadMaxRatio,
// VisibilityOverheadAllowance, VisibilityOverheadBoundText) and applies
// it (VisibilityPerfMode.Bound and WithinBound,
// VisibilityPerfResult.WithinBound). The test computes the bound itself
// from SR-20's literals (1.2 and 1 ms) and checks testkit's against it.
//
// The measurement is testkit.MeasureVisibilityOverhead at its defaults:
// the seeded connector corpus (test/perf/backlog, testkit.VisibilityPerfSeed)
// with synthetic vectors at the live model's dimension, generated into a
// test-owned directory; both arms timed in process at core.QueryPage
// over one store handle, the open arm under the explicit open decision
// and the enforced arm through the caller gate of the resolved
// deployment; only the query texts are embedded live, once each, through
// RECALL_TEI_ENDPOINT. The test logs the helper's summary for the
// ticket (a row per mode with the bound applied and its verdict, and a
// last line with the amended verdict over every mode), then one line per
// mode adding the absolute delta. It fails on any mode over the bound,
// and when a WithinBound verdict (a mode's, or the run's, which the
// summary prints) disagrees with the enforced p95s against the bound.
// Every mode is measured before the test asserts, and a mode's failures
// do not stop the loop, so one miss does not hide another mode's
// numbers.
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
	"time"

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
// p95 on the SR-20 corpus and fails when any mode's enforced p95
// exceeds the amended bound.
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
	var over []string
	for i, m := range res.Modes {
		// The bound from SR-20's literals, independent of testkit's.
		bound := max(time.Duration(float64(m.Open.P95)*1.2), m.Open.P95+time.Millisecond)
		if m.Bound() != bound {
			t.Errorf("%s: Bound() is %s; SR-20 as amended gives %s for open p95 %s",
				m.Mode, visPerfDur(m.Bound()), visPerfDur(bound), visPerfDur(m.Open.P95))
		}
		delta := m.Enforced.P95 - m.Open.P95
		within := m.Enforced.P95 <= bound
		verdict := "within"
		if !within {
			verdict = "OVER"
			over = append(over, string(m.Mode))
		}
		t.Logf("SR-20 %-8s open p95 %s | enforced p95 %s | ratio %.3f | delta %s | bound %s = %s | %s (%d samples per arm)",
			m.Mode, visPerfDur(m.Open.P95), visPerfDur(m.Enforced.P95), m.Ratio, visPerfDelta(delta),
			testkit.VisibilityOverheadBoundText, visPerfDur(bound), verdict, m.Samples)
		if m.WithinBound() != within {
			t.Errorf("%s: WithinBound() is %t; enforced p95 %s against the bound %s says %t",
				m.Mode, m.WithinBound(), visPerfDur(m.Enforced.P95), visPerfDur(bound), within)
		}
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
		if !within {
			t.Errorf("SR-20 %s: enforced p95 %s exceeds the bound %s = %s (open p95 %s, ratio %.3f, delta %s)",
				m.Mode, visPerfDur(m.Enforced.P95), testkit.VisibilityOverheadBoundText, visPerfDur(bound),
				visPerfDur(m.Open.P95), m.Ratio, visPerfDelta(delta))
		}
	}
	if res.WithinBound() != (len(over) == 0) {
		t.Errorf("WithinBound() is %t for the run; the modes over the bound are %v", res.WithinBound(), over)
	}
}

// visPerfDur renders d rounded to the microsecond.
func visPerfDur(d time.Duration) string { return d.Round(time.Microsecond).String() }

// visPerfDelta renders d rounded to the microsecond with an explicit sign.
func visPerfDelta(d time.Duration) string {
	if d < 0 {
		return visPerfDur(d)
	}
	return "+" + visPerfDur(d)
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
