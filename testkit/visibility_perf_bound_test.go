package testkit

// Scope: deterministic visibility-overhead bounds and per-mode verdicts,
// including recorded browse latencies and both terms' inclusive limits.
// No corpus is built and no live latency measurement runs here.

import (
	"testing"
	"time"
)

func TestVisibilityOverheadBound(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name           string
		open, enforced time.Duration
		wantBound      time.Duration
		wantWithin     bool
	}{
		{"browse_run_2", 3963 * time.Microsecond, 5040 * time.Microsecond, 5463 * time.Microsecond, true},
		{"browse_run_3", 3868 * time.Microsecond, 4865 * time.Microsecond, 5368 * time.Microsecond, true},
		{"absolute_limit", 4 * time.Millisecond, 5500 * time.Microsecond, 5500 * time.Microsecond, true},
		{"over_absolute_limit", 4 * time.Millisecond, 5500*time.Microsecond + time.Nanosecond, 5500 * time.Microsecond, false},
		{"ratio_limit", 10 * time.Millisecond, 12 * time.Millisecond, 12 * time.Millisecond, true},
		{"over_ratio_limit", 10 * time.Millisecond, 12*time.Millisecond + time.Nanosecond, 12 * time.Millisecond, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := VisibilityOverheadBound(tc.open); got != tc.wantBound {
				t.Errorf("VisibilityOverheadBound(%s) = %s, want %s", tc.open, got, tc.wantBound)
			}
			mode := VisibilityPerfMode{
				Open:     VisibilityPerfStats{P95: tc.open},
				Enforced: VisibilityPerfStats{P95: tc.enforced},
			}
			if got := mode.Bound(); got != tc.wantBound {
				t.Errorf("Bound() = %s, want %s", got, tc.wantBound)
			}
			if got := mode.WithinBound(); got != tc.wantWithin {
				t.Errorf("WithinBound() = %t, want %t for open p95 %s and enforced p95 %s",
					got, tc.wantWithin, tc.open, tc.enforced)
			}
		})
	}
}
