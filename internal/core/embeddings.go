package core

import (
	"errors"
	"fmt"
)

// ProbeMismatchError is the typed sentinel returned by the embed-worker
// bootstrap when its probed model identity differs from the DB's
// recorded active embedding model ID (SR-1.4). Recall's v1 has no
// online upgrade flow — the active-model row is set once from the
// probe, and any later divergence is a hard stop until an operator
// intervenes.
//
// The message intentionally names E15 (t3.o7w.zn.*) as the future
// home of the upgrade lifecycle. Kept explicit on purpose: E15 REMOVES
// this sentinel and replaces it with the upgrade-mode entry point;
// the E15 breakdown carries that removal note so this file is deleted
// (or trimmed) in lockstep. Until then, IsProbeMismatch is the single
// place callers should test — errors.As on the pointer type keeps the
// swap non-disruptive.
type ProbeMismatchError struct {
	// ActiveModelID is what the DB currently records as active.
	ActiveModelID string
	// ProbedModelID is what the embedder identified itself as at
	// startup.
	ProbedModelID string
}

// Error returns the canonical message. The literal "model changed;
// upgrade flow arrives in E15" is spec text from SR-1.4 / E3
// breakdown — keep it stable so operator runbooks can grep it.
func (e *ProbeMismatchError) Error() string {
	return fmt.Sprintf(
		"model changed; upgrade flow arrives in E15 (active=%q, probed=%q)",
		e.ActiveModelID, e.ProbedModelID,
	)
}

// IsProbeMismatch reports whether err is, or wraps, a
// *ProbeMismatchError. Callers should prefer this helper over a bare
// errors.As so the shape can evolve without a coordinated churn.
func IsProbeMismatch(err error) bool {
	var pme *ProbeMismatchError
	return errors.As(err, &pme)
}
