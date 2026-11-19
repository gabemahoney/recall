package testkit

// The visibility-overhead bound and per-mode verdicts are shared by the
// release measurement and deterministic tests in the untagged suite.

import (
	"fmt"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// Bound: enforced p95 <= max(1.2x open p95, open
// p95 + 1.5 ms), in every mode. VisibilityOverheadMaxRatio is the ratio
// term and VisibilityOverheadAllowance the absolute term; an enforced
// p95 within either is within the bound.
const (
	VisibilityOverheadMaxRatio  = 1.2
	VisibilityOverheadAllowance = 1500 * time.Microsecond
)

// VisibilityOverheadBoundText names the amended bound in log, summary
// and failure lines: "max(1.20 x open p95, open p95 + 1.5ms)".
var VisibilityOverheadBoundText = fmt.Sprintf("max(%.2f x open p95, open p95 + %s)",
	VisibilityOverheadMaxRatio, VisibilityOverheadAllowance)

// VisibilityOverheadBound is the largest enforced p95 the bound
// allows for an open p95 of open: max(VisibilityOverheadMaxRatio x
// open, open + VisibilityOverheadAllowance).
func VisibilityOverheadBound(open time.Duration) time.Duration {
	return max(time.Duration(float64(open)*VisibilityOverheadMaxRatio), open+VisibilityOverheadAllowance)
}

// VisibilityPerfStats are one arm's latencies in one mode.
type VisibilityPerfStats struct {
	P50, P95, Max time.Duration
}

// VisibilityPerfMode is one mode's result.
type VisibilityPerfMode struct {
	// Mode is the query mode.
	Mode coretype.RetrievalMode
	// Samples is the number of timed calls per arm.
	Samples int
	// Open is the explicit open decision; Enforced the accepted
	// caller's full path.
	Open, Enforced VisibilityPerfStats
	// Ratio is Enforced.P95 / Open.P95.
	Ratio float64
	// OpenResults and EnforcedResults are the envelopes the timed calls
	// returned in each arm, summed (both non-zero, or the warm-up would
	// have failed).
	OpenResults, EnforcedResults int
}

// Bound is the largest enforced p95 the bound allows in this
// mode: VisibilityOverheadBound of the open p95.
func (m VisibilityPerfMode) Bound() time.Duration { return VisibilityOverheadBound(m.Open.P95) }

// WithinBound reports whether this mode's enforced p95 is within
// the allowance (at most Bound).
func (m VisibilityPerfMode) WithinBound() bool { return m.Enforced.P95 <= m.Bound() }
