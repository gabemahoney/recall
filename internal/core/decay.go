package core

// Recency-bias decay stage (SR-5.3, E6). This file is the pure algorithm
// piece the top-level Query dispatcher calls after each ranked mode's
// output — post-fusion for hybrid, post raw scoring for semantic/
// lexical — and strictly BEFORE the pagination engine slices. Browse
// never dispatches through this stage (browse ordering is by timestamp
// and there is no similarity score to re-weight; the "no text" guard in
// SR-5.3 falls out of Query's dispatch shape, not from an extra check
// here).
//
// # Formula (SR-5.3)
//
//	weighted = score * 2^(−age_in_days / half_life_days)
//
// where age_in_days is the elapsed time between the envelope's newest
// constituent timestamp and a SUPPLIED reference time, expressed in
// fractional days. The reference time is a parameter — this file never
// reads the wall clock. Callers (QueryPage) freeze the reference at page
// 1 and round-trip it through the cursor so every page in a chain
// computes ages against the same instant (SR-5.4 no-overlap/no-omission).
//
// # Newest-constituent semantics
//
// Envelopes are singletons today (item-shaped, one constituent = the
// item itself), so env.Timestamp IS the newest constituent's timestamp
// by construction (browseEnvelope / semanticEnvelope / lexicalEnvelope
// all copy it verbatim from the underlying Item). E7 chunk envelopes
// will carry multiple constituents; when they land, newestConstituentTS
// grows a case that walks Envelope.Constituents. The signature does not
// change — decay logic stays put.
//
// # Determinism
//
// Post-decay ordering must preserve the per-mode SR-5.4 keyset tiebreak
// so cursor resumption stays valid under bias:
//
//   - Semantic / lexical: score DESC, item-ID DESC on tie.
//   - Hybrid:             score DESC, item-ID ASC on tie.
//
// These directions mirror the pipeline's pinned total order (see
// pagination_engine.go's atOrBefore doc) so a resume slice never stalls
// on the anchor or skips a sibling in an equal-scored cluster.
//
// # Disabled sentinel
//
// applyRecencyDecay is a no-op when halfLifeDays <= 0 (parameter absent
// from the surface). Scores flow through untouched and the input slice
// is returned unmodified. The guards for "filter carries a time range"
// and "browse" are checked at the callsite in query.go so browse mode
// (which never even reaches this file) inherits the no-op naturally and
// a caller that DID pass a positive half-life alongside an after/before
// bound silently gets the identical-to-unbiased result.

import (
	"math"
	"sort"
	"time"

	"github.com/gabemahoney/recall/internal/coretype"
)

// decayFactor is the pure closed-form weight: 2^(−age_in_days /
// halfLifeDays). No I/O, no wall-clock reads. Exposed unexported so
// tests can pin the formula directly (unit tier).
//
// Callers must have already established halfLifeDays > 0; this function
// does not defensively check to keep the hot path a single Pow call.
func decayFactor(newest, ref time.Time, halfLifeDays float64) float64 {
	ageDays := ref.Sub(newest).Hours() / hoursPerDay
	return math.Pow(2, -ageDays/halfLifeDays)
}

// hoursPerDay is the age-conversion constant. Named to avoid the
// SR-10.1 magic-literal complaint spilling into implementation review.
const hoursPerDay = 24

// newestConstituentTS returns the newest constituent timestamp for an
// envelope. Item-shaped envelopes carry exactly one constituent whose
// timestamp is Envelope.Timestamp itself (all three envelope
// constructors copy it verbatim from the Item), so this reduces to
// env.Timestamp today. E7 chunk envelopes will add per-constituent
// timestamps; when they do, this function grows a walk over
// Envelope.Constituents and the callers do not change.
func newestConstituentTS(env coretype.Envelope) time.Time {
	return env.Timestamp
}

// applyRecencyDecay re-scores and re-sorts envs by the SR-5.3 formula.
//
//   - halfLifeDays <= 0 is the disabled sentinel: envs is returned
//     unchanged (no allocation, no re-sort, scores untouched).
//   - Otherwise every envelope's Score is multiplied by decayFactor(newest,
//     ref, halfLifeDays), and the slice is re-sorted by score DESC with a
//     per-mode item-ID tiebreak matching the pipeline's pinned total order.
//
// The mode argument picks the tiebreak direction: hybrid uses ID ASC,
// everything else uses ID DESC. Browse never invokes this function (the
// dispatcher gates on mode), so passing browse in is treated as
// lexical/semantic-style DESC ties — a defensive default rather than a
// panic.
func applyRecencyDecay(envs []coretype.Envelope, halfLifeDays float64, ref time.Time, mode coretype.RetrievalMode) []coretype.Envelope {
	if halfLifeDays <= 0 {
		return envs
	}
	for i := range envs {
		w := decayFactor(newestConstituentTS(envs[i]), ref, halfLifeDays)
		envs[i].Score = envs[i].Score * w
	}
	hybrid := mode == coretype.RetrievalModeHybrid
	sort.SliceStable(envs, func(i, j int) bool {
		if envs[i].Score != envs[j].Score {
			return envs[i].Score > envs[j].Score
		}
		ai := smallestConstituentID(envs[i])
		aj := smallestConstituentID(envs[j])
		if hybrid {
			return ai < aj
		}
		return ai > aj
	})
	return envs
}
