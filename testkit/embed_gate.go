package testkit

// The embedder gate's test helper (SR-17.4, SR-10.5, Resolution 20).
//
// What it reads:
//
//   - In process, the gate's bounded record (ReadGateRecord over
//     embedgate.Gate.Snapshot).
//   - From a subprocess, the RECALL_EMBED_GATE_LOG file (ReadGateLog,
//     ReadGateLogFile) through the gate package's strict decoder. A
//     malformed, truncated or empty line, a batch sequence number seen
//     twice and a stretch edge seen twice are errors, never skipped.
//
// Both return a GateRecord: the admitted batches as the gate's own
// embedgate.BatchRecord values in sequence order, and the stretches
// paired by identity (GateStretch: producer, start, end) in identity
// order. A log holds completed batches only, so the two readers agree
// once every batch has completed.
//
// What it drives: SubmitGateBatch submits one batch of any kind to a
// real gate from its own goroutine and returns a GateSubmission, which
// observes the admission, holds the batch in flight and completes it
// on command. SubmitTopicWork and SubmitBacklog are the synthetic
// Topic-side producer when a test needs to control an admission beside
// the real worker.
//
// What it computes: GateWaitBehindTopic, a message batch's wait behind
// Topic work, which is the part of its gate wait (reached to admitted)
// during which a Topic-side batch was in flight. Its wait while
// in-flight message batches drain ahead of a waiting Topic work batch
// is message-on-message wait and is not counted.
//
// What it checks: the GateCheck functions, each reporting every
// violation and naming the offending batches and stretches, and
// CheckGate, which turns the violations into test failures.
// GateTopicChecks lists the five that hold for every run;
// GateNoTopicViolations is for runs with no Topic-side work.
// "Message work waits" is derived from the record (a stretch open, or a
// message batch that has reached the gate and is not yet admitted),
// never assumed.
//
// Equal instants. The record holds times only, and two events at one
// instant have no recorded order. Every check reads such a tie in the
// gate's favour: a stretch that starts, or a batch that reaches the
// gate, at the very instant of an admission is taken as after it, and
// a flight that ends at the instant of an admission as ended before it.
// A test therefore gives the steps whose order it asserts distinct
// times (in a testing/synctest bubble, by moving the bubble's clock).
//
// Polls: WaitGateWaiting and WaitGateRecord poll the gate's waiting
// count and its record under a wall-clock deadline (GatePollDeadline,
// far beyond need), and fail with what they waited for. They are for
// tests on the wall clock; a test in a synctest bubble steps with
// synctest.Wait instead, since a poll there would move the bubble's
// clock.
//
// Named shapes: the synthetic producer labels (GateProducerA, B and C,
// listed in GateProducers) and the input count of each kind (GateInputs)
// are constants here, so no gate test holds a literal label or count.
//
// This file uses embedgate and worker's exported batch bound. It must never import
// internal/upgrade, whose in-package tests import testkit.
//
// SR-10.1 deny-set: buildDenySet (lint_test.go) needs no change. The
// deny-set guards fixture data (corpus, JSONL, connector, name-lookup,
// poster-filter and Slack fixture text and IDs) that a test could copy
// as a literal and assert on. This file adds no such data: its literals
// are synthetic producer labels, which tests name only through the
// exported constants, and small input counts and durations, which a
// substring lint cannot police without matching every number in the
// tree. Nothing here is host-specific, so the REQ-0 host-neutrality
// rule is unaffected.

import (
	"context"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/worker"
)

// Synthetic message producer labels for gate tests. Labels are
// free-form in the gate; these name no real producer.
const (
	GateProducerA embedgate.Producer = "synthetic_message_a"
	GateProducerB embedgate.Producer = "synthetic_message_b"
	GateProducerC embedgate.Producer = "synthetic_message_c"
)

// GateProducers lists the synthetic producer labels in order.
var GateProducers = []embedgate.Producer{GateProducerA, GateProducerB, GateProducerC}

// Synthetic input counts, distinct per kind so that a record entry's
// count also shows which admit call it came from. GateTopicWorkInputs
// is SR-10.4's exported batch bound.
const (
	GateMessageInputs   = 8
	GateTopicWorkInputs = worker.TopicEmbedMaxInputs
	GateBacklogInputs   = 16
)

// GateInputs returns the synthetic input count of kind k, or 0 for an
// unknown kind.
func GateInputs(k embedgate.Kind) int {
	switch k {
	case embedgate.KindMessage:
		return GateMessageInputs
	case embedgate.KindTopicWork:
		return GateTopicWorkInputs
	case embedgate.KindBacklog:
		return GateBacklogInputs
	}
	return 0
}

// GatePollDeadline bounds every wall-clock wait in this file: a
// backstop far beyond what the gate needs.
const GatePollDeadline = time.Minute

// gatePollInterval is the pause between two reads of a poll.
const gatePollInterval = 2 * time.Millisecond

// GateStretch is one stretch of the record, its two edges paired by
// identity.
type GateStretch struct {
	Producer embedgate.Producer
	ID       uint64
	// Start is zero when the start edge is not in the record (the
	// bounded record dropped it): the stretch began before the record.
	Start time.Time
	// End is zero while the stretch is open.
	End time.Time
}

// Open reports whether the stretch has not ended.
func (s GateStretch) Open() bool { return s.End.IsZero() }

// GateRecord is the gate's record as plain test-side values.
type GateRecord struct {
	// Batches are the admitted batches in sequence order. In process a
	// batch still in flight has a zero Completed; a log holds only
	// completed batches.
	Batches []embedgate.BatchRecord
	// Stretches are in identity order, which is start order.
	Stretches []GateStretch
}

// ReadGateRecord reads g's in-memory record. It fails tb if the record
// does not pair up (a gate bug).
func ReadGateRecord(tb testing.TB, g *embedgate.Gate) GateRecord {
	tb.Helper()
	snap := g.Snapshot()
	rec, err := newGateRecord(snap.Batches, snap.Stretches)
	if err != nil {
		tb.Fatalf("testkit: reading the embedder gate's record: %v", err)
	}
	return rec
}

// ReadGateLog reads a RECALL_EMBED_GATE_LOG stream. Any malformed,
// truncated or empty line, a sequence number seen twice or a stretch
// edge seen twice is an error.
func ReadGateLog(r io.Reader) (GateRecord, error) {
	lines, err := embedgate.DecodeLines(r)
	if err != nil {
		return GateRecord{}, fmt.Errorf("testkit: reading the embedder gate log: %w", err)
	}
	var batches []embedgate.BatchRecord
	var edges []embedgate.StretchEvent
	for _, l := range lines {
		if l.Batch != nil {
			batches = append(batches, *l.Batch)
		} else {
			edges = append(edges, *l.Stretch)
		}
	}
	rec, err := newGateRecord(batches, edges)
	if err != nil {
		return GateRecord{}, fmt.Errorf("testkit: reading the embedder gate log: %w", err)
	}
	return rec, nil
}

// ReadGateLogFile reads the RECALL_EMBED_GATE_LOG file at path, as
// ReadGateLog. A missing file is an error.
func ReadGateLogFile(path string) (GateRecord, error) {
	f, err := os.Open(path)
	if err != nil {
		return GateRecord{}, fmt.Errorf("testkit: opening the embedder gate log: %w", err)
	}
	defer f.Close()
	return ReadGateLog(f)
}

// newGateRecord sorts the batches by sequence number and pairs the
// stretch edges by identity, refusing anything that does not pair.
func newGateRecord(batches []embedgate.BatchRecord, edges []embedgate.StretchEvent) (GateRecord, error) {
	rec := GateRecord{Batches: append([]embedgate.BatchRecord(nil), batches...)}
	sort.Slice(rec.Batches, func(i, j int) bool { return rec.Batches[i].Seq < rec.Batches[j].Seq })
	for i := 1; i < len(rec.Batches); i++ {
		if rec.Batches[i].Seq == rec.Batches[i-1].Seq {
			return GateRecord{}, fmt.Errorf("batch sequence number %d appears twice", rec.Batches[i].Seq)
		}
	}
	byID := map[uint64]*GateStretch{}
	for _, e := range edges {
		s, ok := byID[e.ID]
		if !ok {
			s = &GateStretch{Producer: e.Producer, ID: e.ID}
			byID[e.ID] = s
		}
		if s.Producer != e.Producer {
			return GateRecord{}, fmt.Errorf("stretch %d has edges of two producers, %q and %q", e.ID, s.Producer, e.Producer)
		}
		edge := &s.Start
		if e.Edge == embedgate.EdgeEnd {
			edge = &s.End
		}
		if !edge.IsZero() {
			return GateRecord{}, fmt.Errorf("stretch %d has its %s edge twice", e.ID, e.Edge)
		}
		*edge = e.Time
	}
	for _, s := range byID {
		if !s.Start.IsZero() && !s.End.IsZero() && s.End.Before(s.Start) {
			return GateRecord{}, fmt.Errorf("stretch %d ends before it starts", s.ID)
		}
		rec.Stretches = append(rec.Stretches, *s)
	}
	sort.Slice(rec.Stretches, func(i, j int) bool { return rec.Stretches[i].ID < rec.Stretches[j].ID })
	return rec, nil
}

// GateSubmission is one batch submitted to a real gate from its own
// goroutine: waiting while the admit call blocks, then admitted (in
// flight until Complete) or refused (its context ended first).
type GateSubmission struct {
	kind     embedgate.Kind
	returned chan struct{}
	// batch and err are written before returned is closed.
	batch *embedgate.Batch
	err   error
}

// SubmitGateBatch calls g's admit call for kind with the given input
// count from a new goroutine and returns at once. A message-producer
// stand-in submits KindMessage this way inside its own stretch.
func SubmitGateBatch(ctx context.Context, g *embedgate.Gate, kind embedgate.Kind, inputs int) *GateSubmission {
	s := &GateSubmission{kind: kind, returned: make(chan struct{})}
	go func() {
		defer close(s.returned)
		switch kind {
		case embedgate.KindMessage:
			s.batch, s.err = g.AdmitMessage(ctx, inputs)
		case embedgate.KindTopicWork:
			s.batch, s.err = g.AdmitTopicWork(ctx, inputs)
		case embedgate.KindBacklog:
			s.batch, s.err = g.AdmitBacklog(ctx, inputs)
		default:
			s.err = fmt.Errorf("testkit: no admit call for batch kind %q", kind)
		}
	}()
	return s
}

// SubmitTopicWork submits a synthetic Topic work batch of
// GateTopicWorkInputs inputs.
func SubmitTopicWork(ctx context.Context, g *embedgate.Gate) *GateSubmission {
	return SubmitGateBatch(ctx, g, embedgate.KindTopicWork, GateTopicWorkInputs)
}

// SubmitBacklog submits a synthetic backlog batch of GateBacklogInputs
// inputs.
func SubmitBacklog(ctx context.Context, g *embedgate.Gate) *GateSubmission {
	return SubmitGateBatch(ctx, g, embedgate.KindBacklog, GateBacklogInputs)
}

// Kind returns the submitted batch's kind.
func (s *GateSubmission) Kind() embedgate.Kind { return s.kind }

// Returned is closed once the admit call has returned.
func (s *GateSubmission) Returned() <-chan struct{} { return s.returned }

func (s *GateSubmission) hasReturned() bool {
	select {
	case <-s.returned:
		return true
	default:
		return false
	}
}

// Waiting reports whether the admit call is still blocked.
func (s *GateSubmission) Waiting() bool { return !s.hasReturned() }

// Admitted reports whether the admit call has returned the batch. It
// stays true after Complete.
func (s *GateSubmission) Admitted() bool { return s.hasReturned() && s.err == nil }

// Err returns the admit call's error, or nil while it waits or once it
// admitted the batch.
func (s *GateSubmission) Err() error {
	if !s.hasReturned() {
		return nil
	}
	return s.err
}

// Seq returns the admitted batch's sequence number, or 0 before
// admission.
func (s *GateSubmission) Seq() uint64 {
	if !s.Admitted() {
		return 0
	}
	return s.batch.Seq()
}

// Complete ends the admitted batch's flight (Batch.Done). It fails tb
// if the batch is not admitted.
func (s *GateSubmission) Complete(tb testing.TB) {
	tb.Helper()
	if !s.Admitted() {
		tb.Fatalf("testkit: completing a %s batch that is not admitted (waiting %v, error %v)", s.kind, s.Waiting(), s.Err())
	}
	s.batch.Done()
}

// WaitReturned blocks until the admit call returns, failing tb at
// GatePollDeadline on the wall clock. Not for synctest bubbles.
func (s *GateSubmission) WaitReturned(tb testing.TB) {
	tb.Helper()
	select {
	case <-s.returned:
	case <-time.After(GatePollDeadline):
		tb.Fatalf("testkit: the %s batch's admit call did not return within %s", s.kind, GatePollDeadline)
	}
}

// WaitGateWaiting polls g's waiting count until cond holds, failing tb
// with what at GatePollDeadline. Not for synctest bubbles.
func WaitGateWaiting(tb testing.TB, g *embedgate.Gate, what string, cond func(embedgate.WaitCounts) bool) embedgate.WaitCounts {
	tb.Helper()
	deadline := time.Now().Add(GatePollDeadline)
	for {
		c := g.Waiting()
		if cond(c) {
			return c
		}
		if !time.Now().Before(deadline) {
			tb.Fatalf("testkit: embedder gate: %s: not seen within %s (last waiting count %+v)", what, GatePollDeadline, c)
		}
		time.Sleep(gatePollInterval)
	}
}

// WaitGateRecord polls g's record until cond holds, failing tb with
// what at GatePollDeadline. Not for synctest bubbles.
func WaitGateRecord(tb testing.TB, g *embedgate.Gate, what string, cond func(GateRecord) bool) GateRecord {
	tb.Helper()
	deadline := time.Now().Add(GatePollDeadline)
	for {
		rec := ReadGateRecord(tb, g)
		if cond(rec) {
			return rec
		}
		if !time.Now().Before(deadline) {
			tb.Fatalf("testkit: embedder gate: %s: not seen within %s (last record: %d batches, %d stretches)", what, GatePollDeadline, len(rec.Batches), len(rec.Stretches))
		}
		time.Sleep(gatePollInterval)
	}
}

// GateWaitBehindTopic returns message batch m's wait behind Topic work:
// the part of its gate wait, from reaching the gate to admission,
// during which a Topic-side batch of rec was in flight. It is 0 for a
// batch of another kind.
func GateWaitBehindTopic(rec GateRecord, m embedgate.BatchRecord) time.Duration {
	if m.Kind != embedgate.KindMessage {
		return 0
	}
	var total time.Duration
	for _, t := range rec.Batches {
		if t.Side == embedgate.SideTopic {
			total += gateFlightOverlap(t, m)
		}
	}
	return total
}

// gateFlightOverlap is how long t was in flight while m waited at the
// gate. A flight still open (zero Completed) runs on past m's
// admission.
func gateFlightOverlap(t, m embedgate.BatchRecord) time.Duration {
	lo, hi := t.Admitted, m.Admitted
	if m.Reached.After(lo) {
		lo = m.Reached
	}
	if !t.Completed.IsZero() && t.Completed.Before(hi) {
		hi = t.Completed
	}
	if hi.After(lo) {
		return hi.Sub(lo)
	}
	return 0
}

// GateCheck returns every violation of one SR-10.5 property in rec,
// each naming the batches and stretches involved. None means the
// property holds.
type GateCheck func(rec GateRecord) []string

// GateTopicChecks are the checks that hold for every run, with or
// without Topic-side work.
var GateTopicChecks = []GateCheck{
	GateAlternationViolations,
	GateTopicFlightViolations,
	GateWaitBehindViolations,
	GateMessageShareViolations,
	GateBacklogViolations,
}

// CheckGate runs each check on rec and reports every violation as a
// test failure.
func CheckGate(tb testing.TB, rec GateRecord, checks ...GateCheck) {
	tb.Helper()
	for _, check := range checks {
		for _, v := range check(rec) {
			tb.Errorf("embedder gate: %s", v)
		}
	}
}

// GateAlternationViolations: while message work waits, no two
// Topic-side batches are admitted in a row. Each pair of consecutive
// Topic-side admissions is a violation when message work waited at the
// second one's admission.
func GateAlternationViolations(rec GateRecord) []string {
	var out []string
	for i := 1; i < len(rec.Batches); i++ {
		prev, cur := rec.Batches[i-1], rec.Batches[i]
		if prev.Side != embedgate.SideTopic || cur.Side != embedgate.SideTopic || cur.Seq != prev.Seq+1 {
			continue
		}
		if why := gateMessageWorkAt(rec, cur.Admitted); len(why) > 0 {
			out = append(out, fmt.Sprintf("alternation: %s admitted right after %s while message work waited (%s)",
				gateBatchName(cur), gateBatchName(prev), strings.Join(why, ", ")))
		}
	}
	return out
}

// GateTopicFlightViolations: at most one Topic-side batch is in flight,
// and never while a message batch is. Each batch admitted while an
// earlier batch was in flight, where either is Topic-side, is a
// violation.
func GateTopicFlightViolations(rec GateRecord) []string {
	var out []string
	for i, later := range rec.Batches {
		for _, earlier := range rec.Batches[:i] {
			if earlier.Side != embedgate.SideTopic && later.Side != embedgate.SideTopic {
				continue
			}
			if earlier.Completed.IsZero() || earlier.Completed.After(later.Admitted) {
				out = append(out, fmt.Sprintf("topic-side flight: %s admitted at %s while %s was in flight",
					gateBatchName(later), gateTime(later.Admitted), gateBatchName(earlier)))
			}
		}
	}
	return out
}

// GateWaitBehindViolations: each message batch waits behind at most one
// Topic-side batch, and is admitted when that batch completes (rule 2).
func GateWaitBehindViolations(rec GateRecord) []string {
	var out []string
	for _, m := range rec.Batches {
		if m.Kind != embedgate.KindMessage {
			continue
		}
		var behind []embedgate.BatchRecord
		for _, t := range rec.Batches {
			if t.Side == embedgate.SideTopic && gateFlightOverlap(t, m) > 0 {
				behind = append(behind, t)
			}
		}
		switch {
		case len(behind) > 1:
			out = append(out, fmt.Sprintf("wait behind Topic work: %s waited behind %d Topic-side batches (%s)",
				gateBatchName(m), len(behind), gateBatchNames(behind)))
		case len(behind) == 1 && !m.Admitted.Equal(behind[0].Completed):
			out = append(out, fmt.Sprintf("wait behind Topic work: %s waited behind %s but was admitted at %s, not at its completion (%s)",
				gateBatchName(m), gateBatchName(behind[0]), gateTime(m.Admitted), gateTime(behind[0].Completed)))
		}
	}
	return out
}

// GateMessageShareViolations: while message work waits it gets at least
// every other batch. For each message batch, at most one Topic-side
// batch is admitted while it waits, and a message batch that reaches
// the gate with no Topic-side batch in flight and an empty turn is
// admitted at once (rule 3), whatever Topic work waits.
func GateMessageShareViolations(rec GateRecord) []string {
	var out []string
	for _, m := range rec.Batches {
		if m.Kind != embedgate.KindMessage {
			continue
		}
		var during []embedgate.BatchRecord
		for _, t := range rec.Batches {
			if t.Side == embedgate.SideTopic && t.Admitted.After(m.Reached) && t.Admitted.Before(m.Admitted) {
				during = append(during, t)
			}
		}
		if len(during) > 1 {
			out = append(out, fmt.Sprintf("message share: while %s waited, %d Topic-side batches were admitted (%s)",
				gateBatchName(m), len(during), gateBatchNames(during)))
		}
		if m.Admitted.After(m.Reached) && gateTurnEmptyAt(rec, m) {
			out = append(out, fmt.Sprintf("message share: %s reached the gate at %s with no Topic-side batch in flight and an empty turn, but was admitted only at %s",
				gateBatchName(m), gateTime(m.Reached), gateTime(m.Admitted)))
		}
	}
	return out
}

// gateTurnEmptyAt reports whether the record shows, for certain, no
// Topic-side batch in flight and an empty message turn when m reached
// the gate. Any doubt (a tie, a gap in the sequence numbers, a record
// whose start was dropped) answers false.
func gateTurnEmptyAt(rec GateRecord, m embedgate.BatchRecord) bool {
	r := m.Reached
	var anchor *embedgate.BatchRecord
	for i, t := range rec.Batches {
		if t.Side != embedgate.SideTopic || t.Admitted.After(r) {
			continue
		}
		if t.Completed.IsZero() || !t.Completed.Before(r) {
			return false // in flight when m reached, or completing then
		}
		if anchor == nil || t.Completed.After(anchor.Completed) {
			anchor = &rec.Batches[i]
		}
	}
	from := uint64(1) // the first turn starts at gate creation
	if anchor != nil {
		from = anchor.Seq + 1
	}
	present := make(map[uint64]bool, len(rec.Batches))
	for _, b := range rec.Batches {
		present[b.Seq] = true
	}
	for seq := from; seq < m.Seq; seq++ {
		if !present[seq] {
			return false
		}
	}
	for _, x := range rec.Batches {
		if x.Kind == embedgate.KindMessage && x.Seq >= from && x.Seq != m.Seq && !x.Admitted.After(r) {
			return false // the turn already holds x
		}
	}
	return true
}

// GateBacklogViolations: a backlog batch is admitted only when nothing
// is in flight, no message work waits and no Topic work waits (rule 5).
func GateBacklogViolations(rec GateRecord) []string {
	var out []string
	for _, b := range rec.Batches {
		if b.Kind != embedgate.KindBacklog {
			continue
		}
		for _, x := range rec.Batches {
			if x.Seq < b.Seq && (x.Completed.IsZero() || x.Completed.After(b.Admitted)) {
				out = append(out, fmt.Sprintf("backlog admission: %s admitted at %s while %s was in flight",
					gateBatchName(b), gateTime(b.Admitted), gateBatchName(x)))
			}
		}
		if why := gateMessageWorkAt(rec, b.Admitted); len(why) > 0 {
			out = append(out, fmt.Sprintf("backlog admission: %s admitted at %s while message work waited (%s)",
				gateBatchName(b), gateTime(b.Admitted), strings.Join(why, ", ")))
		}
		for _, w := range rec.Batches {
			if w.Kind == embedgate.KindTopicWork && w.Reached.Before(b.Admitted) && w.Admitted.After(b.Admitted) {
				out = append(out, fmt.Sprintf("backlog admission: %s admitted at %s while %s waited",
					gateBatchName(b), gateTime(b.Admitted), gateBatchName(w)))
			}
		}
	}
	return out
}

// GateNoTopicViolations is the check for a run with no Topic-side
// work: only message batches, each admitted at once (so with zero wait
// behind Topic work and no gate wait at all), and every stretch ended.
func GateNoTopicViolations(rec GateRecord) []string {
	var out []string
	for _, b := range rec.Batches {
		switch {
		case b.Side != embedgate.SideMessage:
			out = append(out, fmt.Sprintf("no Topic work: %s in a run with no Topic-side work", gateBatchName(b)))
		case !b.Admitted.Equal(b.Reached):
			out = append(out, fmt.Sprintf("no Topic work: %s waited %s at the gate", gateBatchName(b), b.Admitted.Sub(b.Reached)))
		}
	}
	for _, s := range rec.Stretches {
		if s.Open() {
			out = append(out, fmt.Sprintf("no Topic work: %s never ended", gateStretchName(s)))
		}
	}
	return out
}

// gateMessageWorkAt names what made message work wait at instant t: each
// stretch open across t and each message batch waiting across t, ties
// read in the gate's favour (see the file comment).
func gateMessageWorkAt(rec GateRecord, t time.Time) []string {
	var why []string
	for _, s := range rec.Stretches {
		if (s.Start.IsZero() || s.Start.Before(t)) && (s.Open() || s.End.After(t)) {
			why = append(why, gateStretchName(s))
		}
	}
	for _, b := range rec.Batches {
		if b.Kind == embedgate.KindMessage && b.Reached.Before(t) && b.Admitted.After(t) {
			why = append(why, gateBatchName(b)+" waiting")
		}
	}
	return why
}

func gateBatchName(b embedgate.BatchRecord) string { return fmt.Sprintf("%s batch %d", b.Kind, b.Seq) }

func gateBatchNames(bs []embedgate.BatchRecord) string {
	names := make([]string, len(bs))
	for i, b := range bs {
		names[i] = gateBatchName(b)
	}
	return strings.Join(names, ", ")
}

func gateStretchName(s GateStretch) string { return fmt.Sprintf("stretch %d of %s", s.ID, s.Producer) }

func gateTime(t time.Time) string {
	if t.IsZero() {
		return "never"
	}
	return t.Format(time.RFC3339Nano)
}

// GateTopicInputViolations checks both in-process and decoded log records.
// Records contain input counts only: worker tests prove the byte bound.
func GateTopicInputViolations(rec GateRecord) []string {
	var out []string
	for _, b := range rec.Batches {
		if b.Side == embedgate.SideTopic && b.Inputs > worker.TopicEmbedMaxInputs {
			out = append(out, fmt.Sprintf("Topic input bound: batch %d has %d inputs, limit %d", b.Seq, b.Inputs, worker.TopicEmbedMaxInputs))
		}
	}
	return out
}

// GateTopicMeasurementWindow starts at the first Topic admission with message
// work waiting, and ends when the caller observes either queue drained. Keep
// complete overlapping batches (including a wait begun before the window), so
// clipping cannot hide a second Topic flight or shorten a message's wait.
func GateTopicMeasurementWindow(rec GateRecord, drained time.Time) (GateRecord, time.Time, error) {
	var start time.Time
	for _, b := range rec.Batches {
		if b.Side == embedgate.SideTopic && len(gateMessageWorkAt(rec, b.Admitted)) > 0 {
			start = b.Admitted
			break
		}
	}
	if start.IsZero() || !drained.After(start) {
		return GateRecord{}, start, fmt.Errorf("no Topic/message measurement window before %s", gateTime(drained))
	}
	window := GateRecord{}
	for _, b := range rec.Batches {
		if !b.Reached.After(drained) && (b.Completed.IsZero() || !b.Completed.Before(start)) {
			window.Batches = append(window.Batches, b)
		}
	}
	for _, s := range rec.Stretches {
		if !s.Start.After(drained) && (s.Open() || !s.End.Before(start)) {
			window.Stretches = append(window.Stretches, s)
		}
	}
	return window, start, nil
}

// GateTopicWaitDurationViolations independently compares the message's total
// wait behind Topic flights with the single longest flight it encountered.
func GateTopicWaitDurationViolations(rec GateRecord) []string {
	var out []string
	for _, m := range rec.Batches {
		if m.Kind != embedgate.KindMessage {
			continue
		}
		var longest time.Duration
		for _, b := range rec.Batches {
			if b.Side == embedgate.SideTopic && gateFlightOverlap(b, m) > 0 && !b.Completed.IsZero() {
				longest = max(longest, b.Completed.Sub(b.Admitted))
			}
		}
		if waited := GateWaitBehindTopic(rec, m); waited > longest {
			out = append(out, fmt.Sprintf("message batch %d waited %s behind Topic work, longer than one Topic batch (%s)", m.Seq, waited, longest))
		}
	}
	return out
}

// CheckGateMessageWindow requires real message admission on both sides of the
// measurement, activity intersecting it, and a producer stretch intersecting
// it. A nonempty queue without any ready producer cannot satisfy this proof.
func CheckGateMessageWindow(rec GateRecord, start, end time.Time) error {
	before, during, after, stretch := false, false, false, false
	for _, b := range rec.Batches {
		if b.Kind != embedgate.KindMessage {
			continue
		}
		before = before || !b.Admitted.After(start)
		after = after || !b.Admitted.Before(end)
		during = during || (!b.Reached.After(end) && (b.Completed.IsZero() || !b.Completed.Before(start)))
	}
	for _, s := range rec.Stretches {
		stretch = stretch || (!s.Start.After(end) && (s.Open() || !s.End.Before(start)))
	}
	if !before || !during || !after || !stretch {
		return fmt.Errorf("message work did not span %s..%s: admission before=%t overlapping=%t after=%t producer stretch=%t", gateTime(start), gateTime(end), before, during, after, stretch)
	}
	return nil
}
