package slack

// Ingest health signals for E14 consumers (design decision D5 of
// E13 t3.o7w.jy.it.8x).
//
// # What this file owns
//
// The ingester package exposes exactly TWO independent booleans and a
// composite:
//
//   - TailConnected      — provided by Tail (tail.go). True while
//                          the Socket Mode session is up.
//   - GapRepairComplete  — provided by GapRepairer (gaprepair.go).
//                          False while gap repair is running or has
//                          failed for at least one channel since the
//                          most recent (re)connect; true when every
//                          eligible channel repaired successfully.
//   - IngestHealthy      — the composite: true iff BOTH of the above
//                          are true.
//
// # What this file does NOT own
//
// Per D5 the ingester exposes SIGNALS ONLY. It does not:
//
//   - Aggregate across sources.
//   - Render human-facing reason strings.
//   - Wire a REST / MCP / metrics surface.
//   - Decide when a signal transition constitutes an operator alert.
//
// Those are E14's job. Keeping health at "one interface, three
// booleans" means E14 can build whatever surface it wants without
// re-touching E13.

// HealthSignals is the read-only view of the two booleans plus their
// composite. Any goroutine may call any method; every method is
// backed by an atomic (or a trivial composition of atomics), so a
// caller polling in a hot loop pays only atomic-load cost.
type HealthSignals interface {
	// TailConnected reports whether the Socket Mode tail is currently
	// connected. Delegates to the underlying Tail.
	TailConnected() bool
	// GapRepairComplete reports whether the most recent (re)connect's
	// gap-repair pass finished with every eligible channel succeeding.
	// False during a repair pass; false after a repair pass in which
	// any channel failed; true only after a fully-successful pass.
	GapRepairComplete() bool
	// IngestHealthy is the composite: TailConnected && GapRepairComplete.
	IngestHealthy() bool
}

// tailConnectedSource is the narrow interface Health depends on for
// the tail signal. *Tail satisfies it via TailConnected(). A test can
// wire a fake without pulling in the whole Tail supervisor.
type tailConnectedSource interface {
	TailConnected() bool
}

// gapRepairCompleteSource is the narrow interface Health depends on
// for the gap-repair signal. *GapRepairer satisfies it via
// GapRepairComplete(). Same fake-friendly shape.
type gapRepairCompleteSource interface {
	GapRepairComplete() bool
}

// Health composes the two independent signal sources into the D5
// interface. Construct via NewHealth; the composite handles nil
// sources by treating an absent source as "false" so a partially
// wired deployment (e.g. serve with the tail but no gap repairer yet)
// still returns a defensible boolean instead of panicking.
type Health struct {
	tail   tailConnectedSource
	repair gapRepairCompleteSource
}

// NewHealth wires the composite. Either source may be nil; a nil
// source reports as `false` for its signal.
func NewHealth(tail tailConnectedSource, repair gapRepairCompleteSource) *Health {
	return &Health{tail: tail, repair: repair}
}

// TailConnected returns the tail's connected signal, or false when
// no tail is wired.
func (h *Health) TailConnected() bool {
	if h == nil || h.tail == nil {
		return false
	}
	return h.tail.TailConnected()
}

// GapRepairComplete returns the gap repairer's completion signal, or
// false when no repairer is wired. A deployment WITHOUT gap repair
// (a pre-t3.o7w.jy.it.8x rollback) reports IngestHealthy=false as
// long as this is the interface; that is the right direction —
// "signal absent" is not "signal green".
func (h *Health) GapRepairComplete() bool {
	if h == nil || h.repair == nil {
		return false
	}
	return h.repair.GapRepairComplete()
}

// IngestHealthy is the composite. True iff both TailConnected and
// GapRepairComplete are true.
func (h *Health) IngestHealthy() bool {
	return h.TailConnected() && h.GapRepairComplete()
}
