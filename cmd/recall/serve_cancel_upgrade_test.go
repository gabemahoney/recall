package main

// The startup-routing log line for a pending upgrade that serve cancels
// because model_config.yaml was set back to the active model (b.8cm).
// Scope: cancelledUpgradeSummary, the part of that line that names the
// abandoned target and the upgrade's progress, for each outcome of
// upgrade.CancelPendingUpgrade: partial vectors deleted, none to delete,
// and a delete that failed after the cancellation took effect.
//
// Two kinds of upgrade-state row reach it:
//
//   - A row that recorded its target at entry (b.uei): the summary
//     always names that target, whatever was deleted, and says whether
//     its partial vectors were deleted, there were none, or not all
//     were deleted.
//   - A legacy row, written before the target was recorded (an upgrade
//     in flight across the version that added it): the target is named
//     from the model IDs whose partial vectors were deleted, reported as
//     not recorded when there were none, and not named when the delete
//     failed (no deletion claimed either).
//
// # Out of scope
//
//   - The cancel route end to end (serve restarted on a reverted config
//     comes up healthy with no pending upgrade):
//     TestUpgrade_StartupRouting_ConfigRevertedMidUpgrade_CancelsAndServes
//     in test/acceptance/upgrade_startup_routing_test.go.
//   - CancelPendingUpgrade itself, including which of its errors wrap
//     upgrade.ErrAbandonedVectorsNotDeleted: internal/upgrade/flip_test.go.
//   - That the row's recorded target reaches the summary: serve's cancel
//     line names it with no partial vectors
//     (TestUpgrade_StartupRouting_ConfigRevertedBeforeFirstBatch_NamesRecordedTarget
//     in test/acceptance), DecideStartup carries the row unchanged
//     (internal/startup/modelcheck_test.go) and the writer records it at
//     entry (internal/availability).
//   - That serve carries on when the vector delete fails on the cancel
//     route: making the store's vector delete fail after the
//     upgrade_state clear committed needs a fault seam in serve or the
//     store that neither has (vec0 is a virtual table, which takes no
//     trigger). The route decides on errors.Is with
//     ErrAbandonedVectorsNotDeleted, whose wrapping flip_test.go pins.

import (
	"strconv"
	"strings"
	"testing"

	"github.com/gabemahoney/recall/testkit"
)

// cancelSummaryThirdModel is a second abandoned target, beside
// testkit.UpgradeFakeModelIDBeta: an earlier upgrade's partial vectors.
const cancelSummaryThirdModel = "cancel-summary-model-gamma"

// TestCancelledUpgradeSummary pins what the summary claims in each
// outcome. With a recorded target: that target quoted, the done/total
// progress, and what became of its partial vectors — never "target not
// recorded", and never another model's ID. With a legacy row: every
// deleted model ID quoted; "target not recorded" when no partial
// vectors existed; and, when the delete failed, no target and no claim
// that the partial vectors were deleted.
func TestCancelledUpgradeSummary(t *testing.T) {
	beta := strconv.Quote(testkit.UpgradeFakeModelIDBeta)
	third := strconv.Quote(cancelSummaryThirdModel)
	for _, tc := range []struct {
		name          string
		target        string // the row's recorded target; "" = legacy row
		deleted       []string
		done, total   int
		cleanupFailed bool
		want          []string
		absent        []string
	}{
		{
			name:   "recorded target, no partial vectors: target still named",
			target: testkit.UpgradeFakeModelIDBeta,
			done:   0, total: 7,
			want:   []string{"to " + beta + " (re-embedded 0 of 7; no partial vectors)"},
			absent: []string{"target not recorded", "partial vectors deleted", "not all deleted"},
		},
		{
			name:    "recorded target, its partial vectors deleted",
			target:  testkit.UpgradeFakeModelIDBeta,
			deleted: []string{testkit.UpgradeFakeModelIDBeta},
			done:    3, total: 7,
			want:   []string{"to " + beta, "re-embedded 3 of 7", "partial vectors deleted"},
			absent: []string{"target not recorded", "no partial vectors", "not all deleted"},
		},
		{
			name:    "recorded target, only another model's leftover vectors deleted",
			target:  testkit.UpgradeFakeModelIDBeta,
			deleted: []string{cancelSummaryThirdModel},
			done:    0, total: 7,
			want:   []string{"to " + beta, "re-embedded 0 of 7", "no partial vectors"},
			absent: []string{third, "target not recorded", "partial vectors deleted", "not all deleted"},
		},
		{
			name:    "recorded target, delete failed after the cancellation",
			target:  testkit.UpgradeFakeModelIDBeta,
			deleted: []string{testkit.UpgradeFakeModelIDBeta},
			done:    3, total: 7, cleanupFailed: true,
			want:   []string{"to " + beta, "re-embedded 3 of 7", "partial vectors not all deleted"},
			absent: []string{"partial vectors deleted", "no partial vectors", "target not recorded"},
		},
		{
			name:    "legacy row: partial vectors of the abandoned target deleted",
			deleted: []string{testkit.UpgradeFakeModelIDBeta},
			done:    3, total: 7,
			want:   []string{"to " + beta, "re-embedded 3 of 7", "partial vectors deleted"},
			absent: []string{"target not recorded", "not all deleted"},
		},
		{
			name:    "legacy row: partial vectors of two abandoned targets deleted",
			deleted: []string{testkit.UpgradeFakeModelIDBeta, cancelSummaryThirdModel},
			done:    5, total: 9,
			want:   []string{beta + ", " + third, "re-embedded 5 of 9", "partial vectors deleted"},
			absent: []string{"target not recorded", "not all deleted"},
		},
		{
			name: "legacy row: no partial vectors, target not recorded",
			done: 0, total: 7,
			want:   []string{"target not recorded", "re-embedded 0 of 7", "no partial vectors"},
			absent: []string{"partial vectors deleted", "not all deleted"},
		},
		{
			name:    "legacy row: delete failed after the cancellation",
			deleted: []string{testkit.UpgradeFakeModelIDBeta},
			done:    3, total: 7, cleanupFailed: true,
			want:   []string{"re-embedded 3 of 7", "partial vectors not all deleted"},
			absent: []string{beta, "partial vectors deleted", "target not recorded"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := cancelledUpgradeSummary(tc.target, tc.deleted, tc.done, tc.total, tc.cleanupFailed)
			for _, s := range tc.want {
				if !strings.Contains(got, s) {
					t.Errorf("summary %q lacks %q", got, s)
				}
			}
			for _, s := range tc.absent {
				if strings.Contains(got, s) {
					t.Errorf("summary %q contains %q", got, s)
				}
			}
		})
	}
}
