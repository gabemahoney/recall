package main

// The startup-routing log line for a pending upgrade that serve cancels
// because model_config.yaml was set back to the active model (b.8cm).
// Scope: cancelledUpgradeSummary, the part of that line that names the
// abandoned target and the upgrade's progress, for each outcome of
// upgrade.CancelPendingUpgrade: partial vectors deleted (the target is
// named from their model IDs), none to delete (the target is not
// recorded), and a delete that failed after the cancellation took effect
// (no target named, no deletion claimed).
//
// # Out of scope
//
//   - The cancel route end to end (serve restarted on a reverted config
//     comes up healthy with no pending upgrade):
//     TestUpgrade_StartupRouting_ConfigRevertedMidUpgrade_CancelsAndServes
//     in test/acceptance/upgrade_startup_routing_test.go.
//   - CancelPendingUpgrade itself, including which of its errors wrap
//     upgrade.ErrAbandonedVectorsNotDeleted: internal/upgrade/flip_test.go.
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
// outcome: every deleted model ID quoted and the done/total progress;
// "target not recorded" when no partial vectors existed; and, when the
// delete failed, no target and no claim that the partial vectors were
// deleted.
func TestCancelledUpgradeSummary(t *testing.T) {
	beta := strconv.Quote(testkit.UpgradeFakeModelIDBeta)
	third := strconv.Quote(cancelSummaryThirdModel)
	for _, tc := range []struct {
		name          string
		deleted       []string
		done, total   int
		cleanupFailed bool
		want          []string
		absent        []string
	}{
		{
			name:    "partial vectors of the abandoned target deleted",
			deleted: []string{testkit.UpgradeFakeModelIDBeta},
			done:    3, total: 7,
			want:   []string{"to " + beta, "re-embedded 3 of 7", "partial vectors deleted"},
			absent: []string{"target not recorded", "not all deleted"},
		},
		{
			name:    "partial vectors of two abandoned targets deleted",
			deleted: []string{testkit.UpgradeFakeModelIDBeta, cancelSummaryThirdModel},
			done:    5, total: 9,
			want:   []string{beta + ", " + third, "re-embedded 5 of 9", "partial vectors deleted"},
			absent: []string{"target not recorded", "not all deleted"},
		},
		{
			name: "no partial vectors: target not recorded",
			done: 0, total: 7,
			want:   []string{"target not recorded", "re-embedded 0 of 7", "no partial vectors"},
			absent: []string{"partial vectors deleted", "not all deleted"},
		},
		{
			name:    "delete failed after the cancellation",
			deleted: []string{testkit.UpgradeFakeModelIDBeta},
			done:    3, total: 7, cleanupFailed: true,
			want:   []string{"re-embedded 3 of 7", "partial vectors not all deleted"},
			absent: []string{beta, "partial vectors deleted", "target not recorded"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := cancelledUpgradeSummary(tc.deleted, tc.done, tc.total, tc.cleanupFailed)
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
