package embedgate

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// Side is the side of the embedder a batch belongs to: message
// embedding or Topic-side embedding.
type Side string

const (
	// SideMessage is message embedding: the item embed worker, the
	// chunk worker and the upgrade re-embed loop.
	SideMessage Side = "message"
	// SideTopic is Topic-side embedding: Topic work and backlog batches.
	SideTopic Side = "topic"
)

// Kind is the kind of an admitted batch. Each kind belongs to one Side.
type Kind string

const (
	// KindMessage is a message batch (SideMessage).
	KindMessage Kind = "message"
	// KindTopicWork is a Topic work batch (SideTopic).
	KindTopicWork Kind = "topic_work"
	// KindBacklog is a backlog batch (SideTopic). It is considered only
	// while no message work and no Topic work is waiting (rule 5).
	KindBacklog Kind = "backlog"
)

// Side returns the side k belongs to, or "" for an unknown kind.
func (k Kind) Side() Side {
	switch k {
	case KindMessage:
		return SideMessage
	case KindTopicWork, KindBacklog:
		return SideTopic
	}
	return ""
}

// Valid reports whether k is one of the three known kinds.
func (k Kind) Valid() bool { return k.Side() != "" }

// Producer is the stable label of a message producer, carried by each
// of its embedding stretches. Labels are free-form; the constants below
// name serve's message producers.
type Producer string

const (
	// ProducerItemEmbed labels the item embed worker's stretches.
	ProducerItemEmbed Producer = "item_embed"
	// ProducerChunk labels the chunk worker's stretches (chunk-text
	// embeds and its embed-health answer).
	ProducerChunk Producer = "chunk"
	// ProducerUpgradeReembed labels the upgrade re-embed loop's
	// stretches.
	ProducerUpgradeReembed Producer = "upgrade_reembed"
)

// DefaultRecordLimit is the record bound used when Options.RecordLimit
// is not positive: the most recent batches and, separately, the most
// recent stretch edges kept by the in-memory record.
const DefaultRecordLimit = 4096

// Options configures a Gate. The zero value is valid: default record
// bound, no log.
type Options struct {
	// RecordLimit bounds each list of the in-memory record (batches and
	// stretch edges). Past it the oldest entries are dropped first. Not
	// positive means DefaultRecordLimit.
	RecordLimit int
	// Log receives one line per completed batch and one per stretch
	// edge. Nil is off. The gate never closes it; its creator does.
	Log *LogSink
}

// Gate is the embedder gate. Create one with New; all methods are safe
// for concurrent use. A nil *Gate is valid and ungated: admission
// returns at once with a nil *Batch, stretches are nil, and nothing is
// recorded or logged.
//
// Definitions (SR-10.5), all evaluated under the gate's own mutex:
//   - message work is waiting while any stretch is open or a message
//     batch waits at the gate;
//   - Topic work is waiting while a Topic work batch waits at the gate;
//     a backlog batch is considered only while no Topic work waits;
//   - a batch is in flight from its admission until Batch.Done;
//   - the message turn is the set of message batches admitted since the
//     last Topic-side batch completed; the first turn starts at New.
//
// Admission rules 1 to 5 are re-evaluated on every stretch start or
// end, every arrival, every completion and every waiter leaving.
type Gate struct {
	log   *LogSink
	limit int

	mu sync.Mutex
	// openStretches counts stretches started and not yet ended.
	openStretches int
	// waiting holds the batches waiting at the gate, per kind, in
	// arrival order.
	waiting map[Kind][]*waiter
	// messageInFlight and topicInFlight count admitted, uncompleted
	// batches of each side. topicInFlight is 0 or 1 (rule 1).
	messageInFlight int
	topicInFlight   int
	// turn is the number of message batches in the current turn.
	turn int
	// seq is the last admission sequence number given out.
	seq uint64
	// stretchID is the last stretch identity given out.
	stretchID uint64

	batches   []BatchRecord
	stretches []StretchEvent
}

// New returns a gate with no open stretch, nothing waiting or in
// flight, and an empty first message turn.
func New(opts Options) *Gate {
	limit := opts.RecordLimit
	if limit <= 0 {
		limit = DefaultRecordLimit
	}
	return &Gate{
		log:     opts.Log,
		limit:   limit,
		waiting: make(map[Kind][]*waiter, 3),
	}
}

// waiter is one batch waiting at the gate. batch is set, and ready
// closed, when the gate admits it.
type waiter struct {
	kind    Kind
	inputs  int
	reached time.Time
	ready   chan struct{}
	batch   *Batch
}

// Batch is an admitted batch, in flight until Done. A nil *Batch (from a
// nil *Gate) is valid: Done does nothing and Seq returns 0.
type Batch struct {
	gate *Gate
	// rec is guarded by gate.mu once the batch is admitted.
	rec  BatchRecord
	done bool
}

// Seq returns the batch's admission sequence number: 1 for the first
// batch the gate admits, then consecutive in admission order.
func (b *Batch) Seq() uint64 {
	if b == nil {
		return 0
	}
	return b.rec.Seq
}

// Kind returns the batch's kind, or "" for a nil *Batch.
func (b *Batch) Kind() Kind {
	if b == nil {
		return ""
	}
	return b.rec.Kind
}

// Done completes the batch: call it once the batch's embed call has
// returned, whatever its outcome. It ends the batch's flight, records
// its completion time, writes its log line and re-evaluates the rules.
// Calls after the first do nothing, so it is safe to defer as well as
// call directly. A batch that is never completed stays in flight and
// holds every Topic-side batch.
func (b *Batch) Done() {
	if b == nil {
		return
	}
	g := b.gate
	g.mu.Lock()
	if b.done {
		g.mu.Unlock()
		return
	}
	b.done = true
	now := clockNow()
	b.rec.Completed = now
	if i, ok := g.batchIndexLocked(b.rec.Seq); ok {
		g.batches[i].Completed = now
	}
	if b.rec.Side == SideTopic {
		g.topicInFlight--
		// Rule 2: a new turn starts, and every message batch then
		// waiting is admitted at once.
		g.turn = 0
		for _, w := range g.waiting[KindMessage] {
			g.admitLocked(w, now)
		}
		g.waiting[KindMessage] = nil
	} else {
		g.messageInFlight--
	}
	g.evaluateLocked(now)
	line := Line{Batch: new(BatchRecord)}
	*line.Batch = b.rec
	g.mu.Unlock()
	g.log.Write(line)
}

// Stretch is one open embedding stretch of a message producer, from
// StartStretch until End. A nil *Stretch (from a nil *Gate) is valid:
// End does nothing and ID returns 0.
type Stretch struct {
	gate     *Gate
	producer Producer
	id       uint64
	ended    bool // guarded by gate.mu
}

// ID returns the stretch identity that pairs its start with its end.
// Identities are unique per gate, starting at 1.
func (s *Stretch) ID() uint64 {
	if s == nil {
		return 0
	}
	return s.id
}

// Producer returns the stretch's producer label.
func (s *Stretch) Producer() Producer {
	if s == nil {
		return ""
	}
	return s.producer
}

// StartStretch opens an embedding stretch for producer p. A stretch runs
// from the moment the producer holds work it will embed next until that
// work's embed call has returned and its result has been written or
// abandoned. While any stretch is open, message work is waiting. Several
// stretches may be open at once. Close it with End, typically deferred,
// so that it ends on every path.
func (g *Gate) StartStretch(p Producer) *Stretch {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	now := clockNow()
	g.stretchID++
	s := &Stretch{gate: g, producer: p, id: g.stretchID}
	g.openStretches++
	ev := StretchEvent{Producer: p, ID: s.id, Edge: EdgeStart, Time: now}
	g.stretches = appendBounded(g.stretches, ev, g.limit)
	g.evaluateLocked(now)
	g.mu.Unlock()
	g.log.Write(Line{Stretch: &ev})
	return s
}

// End closes the stretch. Calls after the first do nothing, so it is
// safe on every path: success, error, cancellation and panic unwinding.
func (s *Stretch) End() {
	if s == nil {
		return
	}
	g := s.gate
	g.mu.Lock()
	if s.ended {
		g.mu.Unlock()
		return
	}
	s.ended = true
	now := clockNow()
	g.openStretches--
	ev := StretchEvent{Producer: s.producer, ID: s.id, Edge: EdgeEnd, Time: now}
	g.stretches = appendBounded(g.stretches, ev, g.limit)
	g.evaluateLocked(now)
	g.mu.Unlock()
	g.log.Write(Line{Stretch: &ev})
}

// AdmitMessage admits one message batch of the given input count,
// blocking until the gate admits it or ctx ends. With no Topic-side
// batch waiting or in flight it returns at once. On admission it returns
// the in-flight batch, which the caller completes with Done when its
// embed call returns. If ctx ends first it returns an error wrapping
// ctx's error (errors.Is works); the batch is then never admitted or
// recorded. A nil *Gate returns (nil, nil) at once.
func (g *Gate) AdmitMessage(ctx context.Context, inputs int) (*Batch, error) {
	return g.admit(ctx, KindMessage, inputs)
}

// AdmitTopicWork admits one Topic work batch of the given input count,
// as AdmitMessage does, under rules 1 and 4.
func (g *Gate) AdmitTopicWork(ctx context.Context, inputs int) (*Batch, error) {
	return g.admit(ctx, KindTopicWork, inputs)
}

// AdmitBacklog admits one backlog batch of the given input count, as
// AdmitMessage does, under rules 1 and 5.
func (g *Gate) AdmitBacklog(ctx context.Context, inputs int) (*Batch, error) {
	return g.admit(ctx, KindBacklog, inputs)
}

func (g *Gate) admit(ctx context.Context, kind Kind, inputs int) (*Batch, error) {
	if g == nil {
		return nil, nil
	}
	g.mu.Lock()
	now := clockNow()
	w := &waiter{kind: kind, inputs: inputs, reached: now, ready: make(chan struct{})}
	g.waiting[kind] = append(g.waiting[kind], w)
	g.evaluateLocked(now)
	if w.batch != nil {
		g.mu.Unlock()
		return w.batch, nil
	}
	if err := ctx.Err(); err != nil {
		g.leaveLocked(w)
		g.mu.Unlock()
		return nil, waitError(kind, err)
	}
	g.mu.Unlock()

	select {
	case <-w.ready:
		return w.batch, nil
	case <-ctx.Done():
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if w.batch != nil {
		// Admitted before the cancellation was seen: it is in flight
		// and recorded, so the caller completes it as usual.
		return w.batch, nil
	}
	g.leaveLocked(w)
	return nil, waitError(kind, ctx.Err())
}

func waitError(kind Kind, err error) error {
	return fmt.Errorf("embedgate: waiting to admit %s batch: %w", kind, err)
}

// leaveLocked removes a waiter that was never admitted and re-evaluates
// the rules, so a vanished batch holds up neither side.
func (g *Gate) leaveLocked(w *waiter) {
	q := g.waiting[w.kind]
	for i, x := range q {
		if x == w {
			g.waiting[w.kind] = append(q[:i:i], q[i+1:]...)
			break
		}
	}
	g.evaluateLocked(clockNow())
}

// messageWorkWaitingLocked: any stretch open, or a message batch waiting.
func (g *Gate) messageWorkWaitingLocked() bool {
	return g.openStretches > 0 || len(g.waiting[KindMessage]) > 0
}

// evaluateLocked applies rules 1, 3, 4 and 5 to the waiting batches.
// Rule 2 is applied by a Topic-side completion before it calls this.
func (g *Gate) evaluateLocked(now time.Time) {
	// Rule 3: a message batch is admitted unless a Topic-side batch is
	// in flight, or a Topic work batch waits and the turn holds a batch.
	for len(g.waiting[KindMessage]) > 0 {
		if g.topicInFlight > 0 || (len(g.waiting[KindTopicWork]) > 0 && g.turn > 0) {
			break
		}
		w := g.waiting[KindMessage][0]
		g.waiting[KindMessage] = g.waiting[KindMessage][1:]
		g.admitLocked(w, now)
	}
	// Rule 1: a Topic-side batch only when nothing is in flight.
	if g.topicInFlight > 0 || g.messageInFlight > 0 {
		return
	}
	// Rule 4: Topic work when no message work waits or the turn holds
	// a batch.
	if q := g.waiting[KindTopicWork]; len(q) > 0 {
		if !g.messageWorkWaitingLocked() || g.turn > 0 {
			g.waiting[KindTopicWork] = q[1:]
			g.admitLocked(q[0], now)
		}
		return
	}
	// Rule 5: backlog only when no message work and no Topic work waits.
	if q := g.waiting[KindBacklog]; len(q) > 0 && !g.messageWorkWaitingLocked() {
		g.waiting[KindBacklog] = q[1:]
		g.admitLocked(q[0], now)
	}
}

// admitLocked admits w: it gets the next sequence number, enters the
// record and flight, joins the turn if it is a message batch, and its
// admit call is released.
func (g *Gate) admitLocked(w *waiter, now time.Time) {
	g.seq++
	side := w.kind.Side()
	b := &Batch{gate: g, rec: BatchRecord{
		Seq:      g.seq,
		Side:     side,
		Kind:     w.kind,
		Inputs:   w.inputs,
		Reached:  w.reached,
		Admitted: now,
	}}
	g.batches = appendBounded(g.batches, b.rec, g.limit)
	if side == SideTopic {
		g.topicInFlight++
	} else {
		g.messageInFlight++
		g.turn++
	}
	w.batch = b
	close(w.ready)
}

// WaitCounts is the number of batches of each kind waiting at the gate:
// arrived and neither admitted nor gone.
type WaitCounts struct {
	Message   int
	TopicWork int
	Backlog   int
}

// Of returns the count for kind k, or 0 for an unknown kind.
func (c WaitCounts) Of(k Kind) int {
	switch k {
	case KindMessage:
		return c.Message
	case KindTopicWork:
		return c.TopicWork
	case KindBacklog:
		return c.Backlog
	}
	return 0
}

// Total returns the number of batches waiting, of every kind.
func (c WaitCounts) Total() int { return c.Message + c.TopicWork + c.Backlog }

// Waiting returns how many batches of each kind wait at the gate now. A
// batch counts from its arrival until it is admitted or its context
// ends, so tests can tell "held at the gate" from "not yet arrived" by
// polling instead of sleeping. A nil *Gate reports zero.
func (g *Gate) Waiting() WaitCounts {
	if g == nil {
		return WaitCounts{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return WaitCounts{
		Message:   len(g.waiting[KindMessage]),
		TopicWork: len(g.waiting[KindTopicWork]),
		Backlog:   len(g.waiting[KindBacklog]),
	}
}
