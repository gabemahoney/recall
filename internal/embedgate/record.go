package embedgate

import "time"

// BatchRecord is one admitted batch in the gate's record and in a batch
// log line. Times are wall-clock UTC with no monotonic reading, so a
// record entry and its decoded log line compare equal with ==. The wait
// behind Topic work is not stored: it is computed from these times.
type BatchRecord struct {
	// Seq is the admission sequence number: 1 for the gate's first
	// admitted batch, then consecutive in admission order.
	Seq uint64 `json:"seq"`
	// Side is Kind.Side().
	Side Side `json:"side"`
	// Kind is message, Topic work or backlog.
	Kind Kind `json:"kind"`
	// Inputs is the batch's input count, as given to the admit call.
	Inputs int `json:"inputs"`
	// Reached is when the batch arrived at the gate.
	Reached time.Time `json:"reached"`
	// Admitted is when the gate admitted it. Equal to Reached for a
	// batch admitted at once.
	Admitted time.Time `json:"admitted"`
	// Completed is when Batch.Done was called. Zero in a Snapshot entry
	// whose batch is still in flight; never zero in a log line.
	Completed time.Time `json:"completed"`
}

// StretchEdge is the start or the end of a stretch.
type StretchEdge string

const (
	// EdgeStart marks StartStretch.
	EdgeStart StretchEdge = "start"
	// EdgeEnd marks the first Stretch.End.
	EdgeEnd StretchEdge = "end"
)

// StretchEvent is one stretch start or end in the gate's record and in
// a stretch log line. Time is wall-clock UTC, as in BatchRecord.
type StretchEvent struct {
	// Producer is the stretch's producer label.
	Producer Producer `json:"producer"`
	// ID is the stretch identity pairing its start with its end.
	ID uint64 `json:"id"`
	// Edge is EdgeStart or EdgeEnd.
	Edge StretchEdge `json:"edge"`
	// Time is when the edge happened.
	Time time.Time `json:"time"`
}

// Record is a copy of the gate's bounded in-memory record (SR-10.5
// Observation), owned by the caller.
type Record struct {
	// Batches are the most recently admitted batches, in sequence
	// order, including those still in flight (Completed zero).
	Batches []BatchRecord
	// Stretches are the most recent stretch starts and ends, in the
	// order they happened.
	Stretches []StretchEvent
}

// Snapshot returns a copy of the record, safe to read while the gate
// keeps running. Each list holds at most Options.RecordLimit entries;
// past that the oldest were dropped first. A nil *Gate returns an empty
// Record.
func (g *Gate) Snapshot() Record {
	if g == nil {
		return Record{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return Record{
		Batches:   append([]BatchRecord(nil), g.batches...),
		Stretches: append([]StretchEvent(nil), g.stretches...),
	}
}

// batchIndexLocked returns the record index of batch seq, if it is
// still held. Batches enter the record in sequence order with no gap,
// so the index follows from the oldest one held.
func (g *Gate) batchIndexLocked(seq uint64) (int, bool) {
	if len(g.batches) == 0 || seq < g.batches[0].Seq {
		return 0, false
	}
	i := int(seq - g.batches[0].Seq)
	return i, i < len(g.batches)
}

// appendBounded appends v and drops the oldest entries past limit.
// Re-slicing from the front lets append move the live entries to a
// fresh array as it grows, so memory stays proportional to limit.
func appendBounded[T any](s []T, v T, limit int) []T {
	s = append(s, v)
	if over := len(s) - limit; over > 0 {
		clear(s[:over])
		s = s[over:]
	}
	return s
}

// clockNow is the gate's clock: wall-clock UTC with the monotonic
// reading stripped, exact under a testing/synctest bubble.
func clockNow() time.Time { return time.Now().UTC() }
