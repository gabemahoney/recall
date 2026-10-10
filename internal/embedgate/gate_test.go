package embedgate_test

// Unit tests of the embedder gate (SR-10.5, SR-17.5, Resolution 20):
// admission rules 1 to 5, message turns, producer stretches, one side
// alone, transparency with no Topic-side work, the two kinds of wait, a
// seeded mixed schedule run through every testkit gate check,
// cancellation, the bounded record, and the RECALL_EMBED_GATE_LOG seam
// at package level.
//
// Every Topic-side batch here is synthetic (testkit.SubmitTopicWork,
// testkit.SubmitBacklog). The message producers are package-local
// stand-ins that open a stretch, submit a batch and hold it in flight.
// The wiring of serve's real producers through the gate, and the seam
// in a served process, are tested with the producers (T2), not here.
//
// The file is an external test package because testkit imports the
// gate: an in-package test importing testkit would be an import cycle.
//
// Determinism: most tests run in a testing/synctest bubble and step
// with synctest.Wait, which returns once every goroutine in the bubble
// is blocked, so each step's admissions have settled before the next.
// advance moves the bubble's synthetic clock between steps (time.Sleep
// inside a bubble returns as soon as every other goroutine is blocked,
// with no wall time passing), so the recorded times are exact and the
// steps whose order a check reads are distinct instants. The log seam
// test that runs on the wall clock waits only through testkit's
// bounded polls on the gate's waiting count and record.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/testkit"
)

// step is the bubble-clock interval advance moves.
const step = time.Second

// rig is one gate inside a synctest bubble.
type rig struct {
	t   *testing.T
	g   *embedgate.Gate
	ctx context.Context
}

// inBubble runs body over a new gate in a synctest bubble. Its context
// ends when body returns, so every submission still waiting returns and
// the bubble can end.
func inBubble(t *testing.T, opts embedgate.Options, body func(r *rig)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		body(&rig{t: t, g: embedgate.New(opts), ctx: ctx})
	})
}

// advance moves the bubble's clock by one step.
func (r *rig) advance() { r.advanceBy(step) }

// advanceBy moves the bubble's clock by d once every other goroutine in
// the bubble is blocked. No wall time passes.
func (r *rig) advanceBy(d time.Duration) { time.Sleep(d) }

// submit submits a batch of kind with its named input count and
// returns once the gate has admitted or held it.
func (r *rig) submit(kind embedgate.Kind) *testkit.GateSubmission {
	return r.submitCtx(r.ctx, kind)
}

func (r *rig) submitCtx(ctx context.Context, kind embedgate.Kind) *testkit.GateSubmission {
	s := testkit.SubmitGateBatch(ctx, r.g, kind, testkit.GateInputs(kind))
	synctest.Wait()
	return s
}

// complete completes each batch and lets the admissions it causes
// settle.
func (r *rig) complete(subs ...*testkit.GateSubmission) {
	r.t.Helper()
	for _, s := range subs {
		s.Complete(r.t)
	}
	synctest.Wait()
}

func (r *rig) admitted(what string, subs ...*testkit.GateSubmission) {
	r.t.Helper()
	for _, s := range subs {
		if !s.Admitted() {
			r.t.Fatalf("%s: the %s batch is not admitted (waiting %v, error %v)", what, s.Kind(), s.Waiting(), s.Err())
		}
	}
}

func (r *rig) held(what string, subs ...*testkit.GateSubmission) {
	r.t.Helper()
	for _, s := range subs {
		if !s.Waiting() {
			r.t.Fatalf("%s: the %s batch is not held at the gate (admitted %v, error %v)", what, s.Kind(), s.Admitted(), s.Err())
		}
	}
}

func (r *rig) record() testkit.GateRecord {
	r.t.Helper()
	return testkit.ReadGateRecord(r.t, r.g)
}

// batchOf returns the record entry of an admitted submission.
func (r *rig) batchOf(rec testkit.GateRecord, s *testkit.GateSubmission) embedgate.BatchRecord {
	r.t.Helper()
	for _, b := range rec.Batches {
		if b.Seq == s.Seq() && s.Seq() != 0 {
			return b
		}
	}
	r.t.Fatalf("no record entry for the %s batch (seq %d)", s.Kind(), s.Seq())
	return embedgate.BatchRecord{}
}

// checkAll runs every check that holds for any run.
func (r *rig) checkAll() {
	r.t.Helper()
	testkit.CheckGate(r.t, r.record(), testkit.GateTopicChecks...)
}

// producer is a message-producer stand-in: one open stretch and at most
// one batch at a time.
type producer struct {
	r       *rig
	stretch *embedgate.Stretch
	sub     *testkit.GateSubmission
}

// open starts a stretch of p.
func (r *rig) open(p embedgate.Producer) *producer {
	st := r.g.StartStretch(p)
	synctest.Wait()
	return &producer{r: r, stretch: st}
}

// submit submits one message batch inside the stretch.
func (p *producer) submit() *testkit.GateSubmission {
	p.sub = p.r.submit(embedgate.KindMessage)
	return p.sub
}

// end ends the stretch.
func (p *producer) end() {
	p.stretch.End()
	synctest.Wait()
}

// holdCase is one schedule in which a subject batch arrives and must be
// held until every release step has run, then admitted. No release
// steps: admitted at once.
type holdCase struct {
	name    string
	subject embedgate.Kind
	// arrange sets the gate up before the subject arrives and returns
	// the release steps in order.
	arrange func(r *rig) []func()
}

func runHoldCases(t *testing.T, cases []holdCase) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, embedgate.Options{}, func(r *rig) {
				releases := c.arrange(r)
				r.advance()
				s := r.submit(c.subject)
				for i, release := range releases {
					r.held(fmt.Sprintf("before release %d of %d", i+1, len(releases)), s)
					r.advance()
					release()
				}
				r.admitted("after the last release", s)
				r.checkAll()
			})
		})
	}
}

// nothing arranges an idle gate.
func nothing(*rig) []func() { return nil }

// inFlight arranges one batch of kind in flight, released by its
// completion.
func inFlight(kind embedgate.Kind) func(r *rig) []func() {
	return func(r *rig) []func() {
		s := r.submit(kind)
		r.admitted("the batch put in flight", s)
		return []func(){func() { r.complete(s) }}
	}
}

// openStretch arranges one open stretch with no batch, released by its
// end.
func openStretch(r *rig) []func() {
	a := r.open(testkit.GateProducerA)
	return []func(){a.end}
}

// TestRule1_TopicSideOnlyWhenNothingInFlight: a Topic-side batch waits
// while any batch, of either side, is in flight.
func TestRule1_TopicSideOnlyWhenNothingInFlight(t *testing.T) {
	runHoldCases(t, []holdCase{
		{"topic work waits while topic work is in flight", embedgate.KindTopicWork, inFlight(embedgate.KindTopicWork)},
		{"backlog waits while topic work is in flight", embedgate.KindBacklog, inFlight(embedgate.KindTopicWork)},
		{"topic work waits while backlog is in flight", embedgate.KindTopicWork, inFlight(embedgate.KindBacklog)},
		{"backlog waits while backlog is in flight", embedgate.KindBacklog, inFlight(embedgate.KindBacklog)},
		{"topic work waits while a message batch is in flight", embedgate.KindTopicWork, inFlight(embedgate.KindMessage)},
		{"backlog waits while a message batch is in flight", embedgate.KindBacklog, inFlight(embedgate.KindMessage)},
	})
}

// TestRule2_TopicSideCompletionAdmitsEveryWaitingMessageBatch: when a
// Topic-side batch completes, the message batches of several producers
// waiting behind it are all admitted at that instant, ahead of Topic
// work queued meanwhile.
func TestRule2_TopicSideCompletionAdmitsEveryWaitingMessageBatch(t *testing.T) {
	for _, kind := range []embedgate.Kind{embedgate.KindTopicWork, embedgate.KindBacklog} {
		t.Run(string(kind)+" completes", func(t *testing.T) {
			inBubble(t, embedgate.Options{}, func(r *rig) {
				x := r.submit(kind)
				r.admitted("the Topic-side batch", x)
				r.advance()
				var msgs []*testkit.GateSubmission
				for _, p := range testkit.GateProducers {
					msgs = append(msgs, r.open(p).submit())
				}
				queued := r.submit(embedgate.KindTopicWork)
				r.held("message batches behind the Topic-side flight", msgs...)
				r.held("Topic work queued behind the Topic-side flight", queued)
				r.advance()
				r.complete(x)
				r.admitted("every waiting message batch at the Topic-side completion", msgs...)
				r.held("Topic work queued while the new turn is in flight", queued)
				if w := r.g.Waiting(); w.Message != 0 {
					t.Fatalf("waiting message batches after the Topic-side completion = %d; want 0", w.Message)
				}
				rec := r.record()
				done := r.batchOf(rec, x).Completed
				for _, m := range msgs {
					if b := r.batchOf(rec, m); !b.Admitted.Equal(done) {
						t.Errorf("message batch %d admitted at %s; want the Topic-side completion %s", b.Seq, b.Admitted, done)
					}
				}
				r.checkAll()
			})
		})
	}
}

// TestRule3_MessageBatchAdmission: a message batch is admitted at once
// unless a Topic-side batch is in flight, or Topic work waits and the
// turn already holds a batch. The cases on a fresh gate also show that
// the first turn starts empty at gate creation.
func TestRule3_MessageBatchAdmission(t *testing.T) {
	runHoldCases(t, []holdCase{
		{"admitted at once with no Topic-side work", embedgate.KindMessage, nothing},
		{
			name:    "admitted at once while Topic work waits and the turn is empty",
			subject: embedgate.KindMessage,
			arrange: func(r *rig) []func() {
				r.open(testkit.GateProducerA)
				tw := r.submit(embedgate.KindTopicWork)
				r.held("Topic work behind the open stretch, with the turn empty", tw)
				return nil
			},
		},
		{
			// Message turns: a message batch arriving while Topic work
			// waits for the turn to drain queues behind that Topic work.
			name:    "held while Topic work waits and the turn holds a batch, then queued behind that Topic work",
			subject: embedgate.KindMessage,
			arrange: func(r *rig) []func() {
				a := r.open(testkit.GateProducerA)
				m := a.submit()
				r.admitted("the turn's first message batch", m)
				r.advance()
				tw := r.submit(embedgate.KindTopicWork)
				r.held("Topic work while the turn's batch is in flight", tw)
				return []func(){
					func() { r.complete(m); r.admitted("Topic work once the turn drained", tw) },
					func() { r.complete(tw) },
				}
			},
		},
		{"held while Topic work is in flight", embedgate.KindMessage, inFlight(embedgate.KindTopicWork)},
		{"held while backlog is in flight", embedgate.KindMessage, inFlight(embedgate.KindBacklog)},
	})
}

// TestRule4_TopicWorkAdmission: a Topic work batch is admitted when
// nothing is in flight and either no message work waits or the turn
// holds a batch.
func TestRule4_TopicWorkAdmission(t *testing.T) {
	runHoldCases(t, []holdCase{
		{"admitted at once with nothing in flight and no message work", embedgate.KindTopicWork, nothing},
		{"held while an open stretch waits with the turn empty, until it ends", embedgate.KindTopicWork, openStretch},
		{
			name:    "admitted once the turn drains, its stretch still open",
			subject: embedgate.KindTopicWork,
			arrange: func(r *rig) []func() {
				a := r.open(testkit.GateProducerA)
				m := a.submit()
				return []func(){func() { r.complete(m) }}
			},
		},
	})
}

// TestRule5_BacklogAdmission: a backlog batch is admitted only when
// nothing is in flight (rule 1's cases), no message work waits and no
// Topic work waits.
func TestRule5_BacklogAdmission(t *testing.T) {
	runHoldCases(t, []holdCase{
		{"admitted at once when all is clear", embedgate.KindBacklog, nothing},
		{"held while a stretch is open", embedgate.KindBacklog, openStretch},
		{
			name:    "held while Topic work waits, which goes first",
			subject: embedgate.KindBacklog,
			arrange: func(r *rig) []func() {
				first := r.submit(embedgate.KindTopicWork)
				waiting := r.submit(embedgate.KindTopicWork)
				r.held("the second Topic work batch", waiting)
				return []func(){
					func() {
						r.complete(first)
						r.admitted("the waiting Topic work batch, ahead of the backlog batch", waiting)
					},
					func() { r.complete(waiting) },
				}
			},
		},
	})
}

// TestRule5_BacklogFlightAndAfter: while a backlog batch is in flight a
// message batch reaching the gate waits behind it, and when it completes
// the next admission is a message batch whenever message work then
// waits.
func TestRule5_BacklogFlightAndAfter(t *testing.T) {
	t.Run("a message batch reaching the gate waits behind it and is admitted next", func(t *testing.T) {
		inBubble(t, embedgate.Options{}, func(r *rig) {
			bl := r.submit(embedgate.KindBacklog)
			r.admitted("the backlog batch", bl)
			r.advance()
			a := r.open(testkit.GateProducerA)
			m := a.submit()
			r.advance()
			tw := r.submit(embedgate.KindTopicWork)
			r.held("the message batch and Topic work during the backlog flight", m, tw)
			r.advance()
			r.complete(bl)
			r.admitted("the message batch at the backlog completion", m)
			r.held("Topic work while the new turn is in flight", tw)
			if m.Seq() != bl.Seq()+1 {
				t.Errorf("message batch seq %d; want %d, right after the backlog batch", m.Seq(), bl.Seq()+1)
			}
			rec := r.record()
			if got := testkit.GateWaitBehindTopic(rec, r.batchOf(rec, m)); got != 2*step {
				t.Errorf("wait behind the backlog batch = %s; want the rest of its flight, %s", got, 2*step)
			}
			r.advance()
			r.complete(m)
			r.admitted("Topic work once the turn drained", tw)
			a.end()
			r.checkAll()
		})
	})
	t.Run("with only a stretch open at its completion, the next admission is a message batch", func(t *testing.T) {
		inBubble(t, embedgate.Options{}, func(r *rig) {
			bl := r.submit(embedgate.KindBacklog)
			r.advance()
			a := r.open(testkit.GateProducerA)
			r.advance()
			tw := r.submit(embedgate.KindTopicWork)
			bl2 := r.submit(embedgate.KindBacklog)
			r.advance()
			r.complete(bl)
			r.held("Topic-side batches while the stretch waits with an empty turn", tw, bl2)
			r.advance()
			m := a.submit()
			r.admitted("the stretch's message batch", m)
			r.advance()
			r.complete(m)
			r.admitted("Topic work once the turn drained", tw)
			r.held("backlog while Topic work is in flight", bl2)
			r.advance()
			a.end()
			r.complete(tw)
			r.admitted("backlog once all is clear", bl2)
			var kinds []embedgate.Kind
			for _, b := range r.record().Batches {
				kinds = append(kinds, b.Kind)
			}
			want := []embedgate.Kind{embedgate.KindBacklog, embedgate.KindMessage, embedgate.KindTopicWork, embedgate.KindBacklog}
			if !reflect.DeepEqual(kinds, want) {
				t.Errorf("admission order %v; want %v", kinds, want)
			}
			r.checkAll()
		})
	})
}

// TestMessageTurns: a turn may hold several message batches and Topic
// work waits for all of them; a new turn starts when a Topic-side batch
// completes. The first turn's start at gate creation is shown by the
// fresh-gate cases of rules 3 and 4, and message batches queueing behind
// Topic work that waits for the drain by rule 3's third case.
func TestMessageTurns(t *testing.T) {
	runHoldCases(t, []holdCase{
		{
			name:    "Topic work waits for every batch of a turn of several",
			subject: embedgate.KindTopicWork,
			arrange: func(r *rig) []func() {
				var releases []func()
				var turn []*testkit.GateSubmission
				for _, p := range testkit.GateProducers {
					m := r.open(p).submit()
					turn = append(turn, m)
					releases = append(releases, func() { r.complete(m) })
				}
				r.admitted("every batch of the turn, concurrently", turn...)
				return releases
			},
		},
		{
			name:    "a new turn starts when a Topic-side batch completes",
			subject: embedgate.KindTopicWork,
			arrange: func(r *rig) []func() {
				a := r.open(testkit.GateProducerA)
				r.complete(a.submit())
				r.advance()
				first := r.submit(embedgate.KindTopicWork)
				r.admitted("Topic work after a drained turn", first)
				return []func(){
					// Its completion empties the turn, so the open
					// stretch holds the subject again.
					func() { r.complete(first) },
					func() {
						m := a.submit()
						r.admitted("the new turn's message batch", m)
						r.advance()
						r.complete(m)
					},
				}
			},
		},
	})
}

// TestStretches_MessageWorkWaiting: an open stretch is message work
// waiting even with no batch at the gate; stretches of different
// producers overlap; a stretch can end with no batch; a second End
// changes nothing. (One stretch holding Topic work until it ends is
// rule 4's second case.)
func TestStretches_MessageWorkWaiting(t *testing.T) {
	runHoldCases(t, []holdCase{
		{
			name:    "overlapping stretches of different producers hold Topic work until the last ends",
			subject: embedgate.KindTopicWork,
			arrange: func(r *rig) []func() {
				a := r.open(testkit.GateProducerA)
				r.advance()
				b := r.open(testkit.GateProducerB)
				return []func(){a.end, b.end}
			},
		},
		{
			name:    "a stretch ended with no batch leaves no message work",
			subject: embedgate.KindTopicWork,
			arrange: func(r *rig) []func() {
				a := r.open(testkit.GateProducerA)
				r.advance()
				a.end()
				return nil
			},
		},
		{
			name:    "a second End of a stretch changes nothing",
			subject: embedgate.KindTopicWork,
			arrange: func(r *rig) []func() {
				a := r.open(testkit.GateProducerA)
				b := r.open(testkit.GateProducerB)
				return []func(){func() { a.end(); a.end() }, b.end}
			},
		},
	})
}

// TestOneSideAlone: with only one side's work, its batches run back to
// back with no gate wait.
func TestOneSideAlone(t *testing.T) {
	const batches = 3
	for _, kind := range []embedgate.Kind{embedgate.KindMessage, embedgate.KindTopicWork, embedgate.KindBacklog} {
		t.Run(string(kind)+" only", func(t *testing.T) {
			inBubble(t, embedgate.Options{}, func(r *rig) {
				var a *producer
				if kind == embedgate.KindMessage {
					a = r.open(testkit.GateProducerA)
				}
				for range batches {
					s := r.submit(kind)
					r.admitted("a batch with nothing else at the gate", s)
					r.advance()
					r.complete(s)
				}
				if a != nil {
					a.end()
				}
				rec := r.record()
				if len(rec.Batches) != batches {
					t.Fatalf("recorded %d batches; want %d", len(rec.Batches), batches)
				}
				for i, b := range rec.Batches {
					if b.Kind != kind || !b.Admitted.Equal(b.Reached) {
						t.Errorf("batch %d: kind %s, gate wait %s; want %s with none", b.Seq, b.Kind, b.Admitted.Sub(b.Reached), kind)
					}
					if i > 0 && !b.Reached.Equal(rec.Batches[i-1].Completed) {
						t.Errorf("batch %d reached the gate at %s; want back to back at the previous completion %s", b.Seq, b.Reached, rec.Batches[i-1].Completed)
					}
				}
				r.checkAll()
			})
		})
	}
}

// TestTransparency_NoTopicSideWork: with no Topic-side work, concurrent
// message batches of several producers are all admitted at once, with
// no gate wait and no wait behind Topic work; a nil gate is ungated.
func TestTransparency_NoTopicSideWork(t *testing.T) {
	t.Run("concurrent producers", func(t *testing.T) {
		inBubble(t, embedgate.Options{}, func(r *rig) {
			var ps []*producer
			var msgs []*testkit.GateSubmission
			for _, p := range testkit.GateProducers {
				pr := r.open(p)
				ps = append(ps, pr)
				msgs = append(msgs, pr.submit())
			}
			r.admitted("every concurrent message batch", msgs...)
			r.advance()
			r.complete(msgs...)
			for _, p := range ps {
				p.end()
			}
			rec := r.record()
			if len(rec.Batches) != len(msgs) {
				t.Fatalf("recorded %d batches; want %d", len(rec.Batches), len(msgs))
			}
			for _, b := range rec.Batches {
				if w := testkit.GateWaitBehindTopic(rec, b); w != 0 {
					t.Errorf("message batch %d waited %s behind Topic work; want 0", b.Seq, w)
				}
			}
			testkit.CheckGate(t, rec, testkit.GateNoTopicViolations)
		})
	})
	t.Run("a nil gate admits at once and records nothing", func(t *testing.T) {
		var g *embedgate.Gate
		st := g.StartStretch(testkit.GateProducerA)
		for _, kind := range []embedgate.Kind{embedgate.KindMessage, embedgate.KindTopicWork, embedgate.KindBacklog} {
			s := testkit.SubmitGateBatch(t.Context(), g, kind, testkit.GateInputs(kind))
			s.WaitReturned(t)
			if s.Err() != nil {
				t.Fatalf("nil gate refused a %s batch: %v", kind, s.Err())
			}
			s.Complete(t)
		}
		st.End()
		if rec := g.Snapshot(); len(rec.Batches)+len(rec.Stretches) != 0 {
			t.Errorf("nil gate recorded %+v; want nothing", rec)
		}
		if w := g.Waiting(); w.Total() != 0 {
			t.Errorf("nil gate waiting count %+v; want zero", w)
		}
	})
}

// TestWaitDefinitions: a message batch's wait behind Topic work is the
// part of its gate wait during which a Topic-side batch was in flight;
// the drain of in-flight message batches ahead of waiting Topic work is
// not counted, and no message batch waits behind more than one
// Topic-side batch.
func TestWaitDefinitions(t *testing.T) {
	behindFlight := func(kind embedgate.Kind) func(r *rig) *testkit.GateSubmission {
		return func(r *rig) *testkit.GateSubmission {
			x := r.submit(kind)
			r.advance()
			m := r.open(testkit.GateProducerA).submit()
			r.advance()
			r.advance()
			r.advance()
			r.complete(x)
			return m
		}
	}
	cases := []struct {
		name         string
		schedule     func(r *rig) *testkit.GateSubmission // returns the measured message batch
		wantGateWait time.Duration
		wantBehind   time.Duration
	}{
		{"reaching the gate during a Topic work flight: the rest of that flight", behindFlight(embedgate.KindTopicWork), 3 * step, 3 * step},
		{"reaching the gate during a backlog flight: the rest of that flight", behindFlight(embedgate.KindBacklog), 3 * step, 3 * step},
		{
			name: "the drain of the turn ahead of waiting Topic work is not counted",
			schedule: func(r *rig) *testkit.GateSubmission {
				first := r.open(testkit.GateProducerA).submit()
				r.advance()
				tw := r.submit(embedgate.KindTopicWork)
				r.advance()
				m := r.open(testkit.GateProducerB).submit()
				r.advance()
				r.advance()
				r.complete(first)
				r.admitted("Topic work once the turn drained", tw)
				r.advance()
				r.advance()
				r.advance()
				r.complete(tw)
				return m
			},
			wantGateWait: 5 * step,
			wantBehind:   3 * step,
		},
		{
			name: "with more Topic-side batches queued, only the one in flight is waited behind",
			schedule: func(r *rig) *testkit.GateSubmission {
				x := r.submit(embedgate.KindTopicWork)
				queued := []*testkit.GateSubmission{r.submit(embedgate.KindTopicWork), r.submit(embedgate.KindBacklog)}
				r.advance()
				m := r.open(testkit.GateProducerA).submit()
				r.advance()
				r.advance()
				r.complete(x)
				r.held("the queued Topic-side batches behind the new turn", queued...)
				return m
			},
			wantGateWait: 2 * step,
			wantBehind:   2 * step,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, embedgate.Options{}, func(r *rig) {
				m := c.schedule(r)
				r.admitted("the measured message batch", m)
				rec := r.record()
				b := r.batchOf(rec, m)
				if got := b.Admitted.Sub(b.Reached); got != c.wantGateWait {
					t.Errorf("gate wait = %s; want %s", got, c.wantGateWait)
				}
				if got := testkit.GateWaitBehindTopic(rec, b); got != c.wantBehind {
					t.Errorf("wait behind Topic work = %s; want %s", got, c.wantBehind)
				}
				testkit.CheckGate(t, rec, testkit.GateWaitBehindViolations)
			})
		})
	}
}

// mixedSteps is the number of random actions in a mixed schedule.
const mixedSteps = 1500

// TestMixedSchedule_AllChecksHold drives the gate with a seeded random
// schedule of three message producers (stretches, batches, completions)
// and Topic work and backlog submissions, then runs every check that
// holds for any run on the record.
func TestMixedSchedule_AllChecksHold(t *testing.T) {
	for _, seed := range []uint64{1, 2, 3} {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			inBubble(t, embedgate.Options{}, func(r *rig) {
				rng := rand.New(rand.NewPCG(seed, seed))
				pause := func() { r.advanceBy(time.Duration(1+rng.IntN(5)) * time.Millisecond) }
				ps := make([]*producer, len(testkit.GateProducers))
				var topic []*testkit.GateSubmission
				completeTopic := func() bool {
					for i, s := range topic {
						if s.Admitted() {
							r.complete(s)
							topic = append(topic[:i:i], topic[i+1:]...)
							return true
						}
					}
					return false
				}
				for range mixedSteps {
					i := rng.IntN(len(ps))
					p := ps[i]
					switch rng.IntN(7) {
					case 0:
						if p == nil {
							ps[i] = r.open(testkit.GateProducers[i])
						}
					case 1:
						if p != nil && p.sub == nil {
							p.submit()
						}
					case 2:
						if p != nil && p.sub != nil && p.sub.Admitted() {
							r.complete(p.sub)
							p.sub = nil
						}
					case 3:
						if p != nil && p.sub == nil {
							p.end()
							ps[i] = nil
						}
					case 4:
						if len(topic) < 2 {
							topic = append(topic, r.submit(embedgate.KindTopicWork))
						}
					case 5:
						if len(topic) < 2 {
							topic = append(topic, r.submit(embedgate.KindBacklog))
						}
					case 6:
						completeTopic()
					}
					pause()
				}
				// Drain: one completion or stretch end per step, until
				// nothing is left; no possible step means the gate holds
				// work it can never admit.
				for {
					progressed := completeTopic()
					for i, p := range ps {
						if progressed || p == nil {
							continue
						}
						switch {
						case p.sub != nil && p.sub.Admitted():
							r.complete(p.sub)
							p.sub = nil
							progressed = true
						case p.sub == nil:
							p.end()
							ps[i] = nil
							progressed = true
						}
					}
					if !progressed {
						break
					}
					pause()
				}
				if w := r.g.Waiting(); w.Total() != 0 || len(topic) != 0 {
					t.Fatalf("drain stuck: %+v waiting at the gate", w)
				}
				rec := r.record()
				testkit.CheckGate(t, rec, testkit.GateTopicChecks...)

				counts := map[embedgate.Kind]int{}
				var behind, heldWork int
				for _, b := range rec.Batches {
					counts[b.Kind]++
					if testkit.GateWaitBehindTopic(rec, b) > 0 {
						behind++
					}
					if b.Kind == embedgate.KindTopicWork && b.Admitted.After(b.Reached) {
						heldWork++
					}
				}
				t.Logf("seed %d: %v batches; %d message batches waited behind Topic work; %d Topic work batches held", seed, counts, behind, heldWork)
				if counts[embedgate.KindMessage] == 0 || counts[embedgate.KindTopicWork] == 0 || counts[embedgate.KindBacklog] == 0 || behind == 0 || heldWork == 0 {
					t.Errorf("seed %d does not exercise the gate: every kind admitted, some message batch behind Topic work and some Topic work held are all needed", seed)
				}
			})
		})
	}
}

// TestCancellation: a batch whose context ends while it waits leaves the
// gate unrecorded, and its departure re-runs the rules.
func TestCancellation(t *testing.T) {
	cases := []struct {
		name string
		kind embedgate.Kind // the batch whose context ends
		// hold sets the gate up before the batch arrives.
		hold func(r *rig)
		// behind submits batches after it that it holds; they must be
		// admitted once it leaves.
		behind       func(r *rig) []*testkit.GateSubmission
		cancelFirst  bool // its context ended before it reached the gate
		wantAdmitted bool
	}{
		{
			name: "a message batch waiting behind Topic work",
			kind: embedgate.KindMessage,
			hold: func(r *rig) { r.submit(embedgate.KindTopicWork) },
		},
		{
			name: "a backlog batch waiting behind an open stretch",
			kind: embedgate.KindBacklog,
			hold: func(r *rig) { r.open(testkit.GateProducerA) },
		},
		{
			name: "a Topic work batch waiting for the turn to drain releases the message batches held behind it",
			kind: embedgate.KindTopicWork,
			hold: func(r *rig) { r.open(testkit.GateProducerA).submit() },
			behind: func(r *rig) []*testkit.GateSubmission {
				return []*testkit.GateSubmission{r.open(testkit.GateProducerB).submit(), r.open(testkit.GateProducerC).submit()}
			},
		},
		{
			name:        "a batch whose context ended before it reached a held gate is refused at once",
			kind:        embedgate.KindMessage,
			hold:        func(r *rig) { r.submit(embedgate.KindTopicWork) },
			cancelFirst: true,
		},
		{
			name:         "a batch whose context ended before it reached an open gate is admitted",
			kind:         embedgate.KindMessage,
			hold:         func(*rig) {},
			cancelFirst:  true,
			wantAdmitted: true,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			inBubble(t, embedgate.Options{}, func(r *rig) {
				c.hold(r)
				before := len(r.record().Batches)
				ctx, cancel := context.WithCancel(r.ctx)
				if c.cancelFirst {
					cancel()
				}
				s := r.submitCtx(ctx, c.kind)
				var behind []*testkit.GateSubmission
				if c.behind != nil {
					behind = c.behind(r)
					r.held("batches behind the one about to leave", behind...)
				}
				r.advance()
				cancel()
				synctest.Wait()
				if c.wantAdmitted {
					r.admitted("the batch admitted as it arrived", s)
					if got := len(r.record().Batches); got != before+1 {
						t.Errorf("recorded %d batches; want %d", got, before+1)
					}
					return
				}
				if !errors.Is(s.Err(), context.Canceled) {
					t.Fatalf("admit error = %v; want one wrapping context.Canceled", s.Err())
				}
				if n := r.g.Waiting().Of(c.kind); n != 0 {
					t.Errorf("%d %s batches still counted waiting; want 0", n, c.kind)
				}
				r.admitted("the batches its departure releases", behind...)
				for _, b := range r.record().Batches {
					if b.Kind == c.kind {
						t.Errorf("the record holds %s batch %d; want none of that kind", b.Kind, b.Seq)
					}
				}
			})
		})
	}
}

// TestRecord_EntriesAndTimes: each admitted batch carries its sequence
// number, side, kind, input count and its reached, admitted and
// completed times (completed zero while in flight), in sequence order;
// stretch starts and ends are recorded per producer in event order.
func TestRecord_EntriesAndTimes(t *testing.T) {
	inBubble(t, embedgate.Options{}, func(r *rig) {
		t0 := time.Now().UTC()
		at := func(n int) time.Time { return t0.Add(time.Duration(n) * step) }
		a := r.open(testkit.GateProducerA) // t0
		r.advance()
		m := a.submit() // t0+1, admitted at once
		r.advance()
		b := r.open(testkit.GateProducerB) // t0+2
		tw := r.submit(embedgate.KindTopicWork)
		r.advance()
		r.complete(m) // t0+3: Topic work admitted, the turn holding m
		r.advance()
		a.end() // t0+4
		b.end()
		bl := r.submit(embedgate.KindBacklog)
		r.advance()
		r.complete(tw) // t0+5: backlog admitted, left in flight
		r.admitted("the record's batches", m, tw, bl)

		want := embedgate.Record{
			Batches: []embedgate.BatchRecord{
				{Seq: 1, Side: embedgate.SideMessage, Kind: embedgate.KindMessage, Inputs: testkit.GateMessageInputs, Reached: at(1), Admitted: at(1), Completed: at(3)},
				{Seq: 2, Side: embedgate.SideTopic, Kind: embedgate.KindTopicWork, Inputs: testkit.GateTopicWorkInputs, Reached: at(2), Admitted: at(3), Completed: at(5)},
				{Seq: 3, Side: embedgate.SideTopic, Kind: embedgate.KindBacklog, Inputs: testkit.GateBacklogInputs, Reached: at(4), Admitted: at(5)},
			},
			Stretches: []embedgate.StretchEvent{
				{Producer: testkit.GateProducerA, ID: 1, Edge: embedgate.EdgeStart, Time: at(0)},
				{Producer: testkit.GateProducerB, ID: 2, Edge: embedgate.EdgeStart, Time: at(2)},
				{Producer: testkit.GateProducerA, ID: 1, Edge: embedgate.EdgeEnd, Time: at(4)},
				{Producer: testkit.GateProducerB, ID: 2, Edge: embedgate.EdgeEnd, Time: at(4)},
			},
		}
		if got := r.g.Snapshot(); !reflect.DeepEqual(got, want) {
			t.Errorf("Snapshot:\n got %+v\nwant %+v", got, want)
		}
		wantPaired := []testkit.GateStretch{
			{Producer: testkit.GateProducerA, ID: 1, Start: at(0), End: at(4)},
			{Producer: testkit.GateProducerB, ID: 2, Start: at(2), End: at(4)},
		}
		if got := r.record().Stretches; !reflect.DeepEqual(got, wantPaired) {
			t.Errorf("paired stretches:\n got %+v\nwant %+v", got, wantPaired)
		}
	})
}

// TestRecord_BoundDropsOldestFirst: past the bound each list keeps its
// newest entries, and completing a batch whose entry was dropped
// changes nothing in the record.
func TestRecord_BoundDropsOldestFirst(t *testing.T) {
	const limit = 3
	inBubble(t, embedgate.Options{RecordLimit: limit}, func(r *rig) {
		first := r.submit(embedgate.KindMessage) // seq 1, left in flight
		// Seqs 2 to 5 and stretches 1 to 4.
		for i := range 4 {
			p := r.open(testkit.GateProducers[i%len(testkit.GateProducers)])
			s := p.submit()
			r.advance()
			r.complete(s)
			p.end()
		}
		before := r.g.Snapshot()
		r.complete(first)
		after := r.g.Snapshot()
		if !reflect.DeepEqual(after, before) {
			t.Errorf("completing a dropped batch changed the record:\nbefore %+v\n after %+v", before, after)
		}
		var seqs []uint64
		for _, b := range after.Batches {
			seqs = append(seqs, b.Seq)
		}
		if want := []uint64{3, 4, 5}; !reflect.DeepEqual(seqs, want) {
			t.Errorf("batch seqs kept %v; want %v", seqs, want)
		}
		var edges []string
		for _, e := range after.Stretches {
			edges = append(edges, fmt.Sprintf("%d %s", e.ID, e.Edge))
		}
		if want := []string{"3 end", "4 start", "4 end"}; !reflect.DeepEqual(edges, want) {
			t.Errorf("stretch edges kept %v; want %v", edges, want)
		}
		paired := r.record().Stretches
		if len(paired) != 2 || !paired[0].Start.IsZero() || paired[0].End.IsZero() || paired[1].Start.IsZero() {
			t.Errorf("paired stretches %+v; want stretch 3 with its start dropped and stretch 4 whole", paired)
		}
	})
}

// sampleSchedule runs Topic work, a message batch held behind it inside
// a stretch, and a backlog batch.
func sampleSchedule(r *rig) {
	tw := r.submit(embedgate.KindTopicWork)
	r.advance()
	a := r.open(testkit.GateProducerA)
	m := a.submit()
	r.held("the message batch behind Topic work", m)
	r.advance()
	r.complete(tw)
	r.admitted("the message batch at the Topic work completion", m)
	r.advance()
	r.complete(m)
	a.end()
	bl := r.submit(embedgate.KindBacklog)
	r.admitted("the backlog batch once all is clear", bl)
	r.advance()
	r.complete(bl)
}

// TestLogSeam_AppendsLines: with RECALL_EMBED_GATE_LOG naming a file,
// the gate appends one line per completed batch and one per stretch
// edge, keeping what the file held, and the lines read back equal the
// in-memory record. Runs on the wall clock, waiting through testkit's
// bounded polls. Not parallel: it sets the variable with t.Setenv.
func TestLogSeam_AppendsLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "embed-gate.log")
	existing := []byte("content from an earlier run\n")
	if err := os.WriteFile(path, existing, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(embedgate.EnvLog, path)
	sink := embedgate.LogSinkFromEnv()
	if sink == nil {
		t.Fatalf("LogSinkFromEnv() = nil with %s set", embedgate.EnvLog)
	}
	g := embedgate.New(embedgate.Options{Log: sink})
	ctx := t.Context()

	tw := testkit.SubmitTopicWork(ctx, g)
	tw.WaitReturned(t)
	st := g.StartStretch(testkit.GateProducerA)
	m := testkit.SubmitGateBatch(ctx, g, embedgate.KindMessage, testkit.GateMessageInputs)
	testkit.WaitGateWaiting(t, g, "the message batch held behind the Topic work batch",
		func(c embedgate.WaitCounts) bool { return c.Message == 1 })
	tw.Complete(t)
	testkit.WaitGateRecord(t, g, "the held message batch admitted at the Topic work completion",
		func(rec testkit.GateRecord) bool { return len(rec.Batches) == 2 })
	m.WaitReturned(t)
	m.Complete(t)
	st.End()
	bl := testkit.SubmitBacklog(ctx, g)
	bl.WaitReturned(t)
	bl.Complete(t)
	if err := sink.Close(); err != nil {
		t.Fatalf("closing the sink: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(data, existing) {
		t.Fatalf("the log no longer starts with its earlier content: %q", data)
	}
	appended := data[len(existing):]
	if n := bytes.Count(appended, []byte("\n")); n != 5 {
		t.Errorf("appended %d lines; want 5 (three batches, one stretch start, one end)", n)
	}
	fromLog, err := testkit.ReadGateLog(bytes.NewReader(appended))
	if err != nil {
		t.Fatalf("reading the appended lines: %v", err)
	}
	if inMemory := testkit.ReadGateRecord(t, g); !reflect.DeepEqual(fromLog, inMemory) {
		t.Errorf("log and in-memory record differ:\n log %+v\n mem %+v", fromLog, inMemory)
	}
	testkit.CheckGate(t, fromLog, testkit.GateTopicChecks...)
}

// TestLogSeam_OffWritesNothing: with RECALL_EMBED_GATE_LOG unset or
// empty there is no sink and no file appears. Not parallel: it uses
// t.Setenv and t.Chdir.
func TestLogSeam_OffWritesNothing(t *testing.T) {
	cases := []struct {
		name string
		set  func(t *testing.T)
	}{
		{"unset", func(t *testing.T) {
			t.Setenv(embedgate.EnvLog, "")
			if err := os.Unsetenv(embedgate.EnvLog); err != nil {
				t.Fatal(err)
			}
		}},
		{"empty", func(t *testing.T) { t.Setenv(embedgate.EnvLog, "") }},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			t.Chdir(dir)
			c.set(t)
			sink := embedgate.LogSinkFromEnv()
			if sink != nil {
				t.Fatalf("LogSinkFromEnv() = %v; want nil (off)", sink)
			}
			inBubble(t, embedgate.Options{Log: sink}, sampleSchedule)
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
				t.Errorf("working directory holds %v (error %v); want nothing written", entries, err)
			}
		})
	}
}

// TestLogSeam_UnopenablePathLeavesAdmissionUnchanged: a path that cannot
// be opened writes nothing, and the gate admits exactly as it does with
// no log (each bubble's clock starts at the same instant, so the two
// records compare whole). Not parallel: it uses t.Setenv.
func TestLogSeam_UnopenablePathLeavesAdmissionUnchanged(t *testing.T) {
	missingDir := filepath.Join(t.TempDir(), "missing")
	t.Setenv(embedgate.EnvLog, filepath.Join(missingDir, "embed-gate.log"))
	sink := embedgate.LogSinkFromEnv()
	if sink == nil {
		t.Fatalf("LogSinkFromEnv() = nil with %s set", embedgate.EnvLog)
	}
	defer sink.Close()
	var withSink, withoutLog embedgate.Record
	inBubble(t, embedgate.Options{Log: sink}, func(r *rig) { sampleSchedule(r); withSink = r.g.Snapshot() })
	inBubble(t, embedgate.Options{}, func(r *rig) { sampleSchedule(r); withoutLog = r.g.Snapshot() })
	if !reflect.DeepEqual(withSink, withoutLog) {
		t.Errorf("admission differs with an unopenable log:\n with %+v\n  off %+v", withSink, withoutLog)
	}
	if _, err := os.Stat(missingDir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("stat %s: %v; want it never created", missingDir, err)
	}
}
