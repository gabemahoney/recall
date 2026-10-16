package testkit

// Self-tests for the embedder gate helper (embed_gate.go, SR-17.4).
// Its checks decide pass or fail for every later gate test, so each one
// is pinned here on hand-built records: a conforming record yields no
// violation, and a violating one yields exactly its violations, each
// naming the batches and stretches involved. Also pinned: the wait
// behind Topic work on hand-built records, and the two readers (the log
// reader returns what the in-process reader returns for a well-formed
// log, and refuses a malformed one).
//
// Not covered here: the gate's own behaviour, and the checks over real
// gate runs (internal/embedgate/gate_test.go).

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gabemahoney/recall/internal/embedgate"
	"github.com/gabemahoney/recall/internal/worker"
)

// gateSelfT0 is the origin of the hand-built records' times.
var gateSelfT0 = time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)

// gateSelfOpen marks a batch still in flight or a stretch still open.
const gateSelfOpen = -1

// gateSelfAt is gateSelfT0 plus s seconds.
func gateSelfAt(s int) time.Time { return gateSelfT0.Add(time.Duration(s) * time.Second) }

// gateSelfBatch builds a record entry; times are seconds from
// gateSelfT0, and completed gateSelfOpen leaves the batch in flight.
func gateSelfBatch(seq uint64, kind embedgate.Kind, reached, admitted, completed int) embedgate.BatchRecord {
	b := embedgate.BatchRecord{
		Seq:      seq,
		Side:     kind.Side(),
		Kind:     kind,
		Inputs:   GateInputs(kind),
		Reached:  gateSelfAt(reached),
		Admitted: gateSelfAt(admitted),
	}
	if completed != gateSelfOpen {
		b.Completed = gateSelfAt(completed)
	}
	return b
}

func gateSelfMsg(seq uint64, reached, admitted, completed int) embedgate.BatchRecord {
	return gateSelfBatch(seq, embedgate.KindMessage, reached, admitted, completed)
}

func gateSelfWork(seq uint64, reached, admitted, completed int) embedgate.BatchRecord {
	return gateSelfBatch(seq, embedgate.KindTopicWork, reached, admitted, completed)
}

func gateSelfBacklog(seq uint64, reached, admitted, completed int) embedgate.BatchRecord {
	return gateSelfBatch(seq, embedgate.KindBacklog, reached, admitted, completed)
}

// gateSelfStretch builds a paired stretch; end gateSelfOpen leaves it
// open.
func gateSelfStretch(id uint64, p embedgate.Producer, start, end int) GateStretch {
	s := GateStretch{Producer: p, ID: id, Start: gateSelfAt(start)}
	if end != gateSelfOpen {
		s.End = gateSelfAt(end)
	}
	return s
}

func gateSelfRecord(stretches []GateStretch, batches ...embedgate.BatchRecord) GateRecord {
	return GateRecord{Batches: batches, Stretches: stretches}
}

func TestGateTopicMeasurementWindow(t *testing.T) {
	for _, violate := range []bool{false, true} {
		t.Run(fmt.Sprintf("violate=%t", violate), func(t *testing.T) {
			rec := gateSelfRecord([]GateStretch{gateSelfStretch(1, GateProducerA, 0, 10)},
				gateSelfWork(1, 1, 1, 3), gateSelfMsg(2, 2, 3, 4))
			if violate {
				rec.Batches = []embedgate.BatchRecord{gateSelfWork(1, 1, 1, 3), gateSelfWork(2, 2, 3, 5), gateSelfMsg(3, 2, 5, 6)}
			}
			window, start, err := GateTopicMeasurementWindow(rec, gateSelfAt(10))
			if err != nil || !start.Equal(gateSelfAt(1)) || len(window.Batches) != len(rec.Batches) {
				t.Fatalf("window=%+v start=%v err=%v", window, start, err)
			}
			got := GateTopicWaitDurationViolations(window)
			if !violate && len(got) != 0 {
				t.Fatal(got)
			}
			if violate && (len(got) != 1 || !strings.Contains(got[0], "message batch 3")) {
				t.Fatalf("violation must name batch: %v", got)
			}
		})
	}
	if _, _, err := GateTopicMeasurementWindow(GateRecord{}, gateSelfAt(10)); err == nil {
		t.Fatal("empty window accepted")
	}
}

func TestGateMessageMeasurementActivity(t *testing.T) {
	for _, name := range []string{"active producers", "queue only", "no before admission", "no after admission", "no stretch", "activity outside interval"} {
		t.Run(name, func(t *testing.T) {
			rec := gateSelfRecord([]GateStretch{gateSelfStretch(1, GateProducerA, 0, 10)}, gateSelfMsg(1, 0, 1, 2), gateSelfMsg(2, 3, 4, 5), gateSelfMsg(3, 8, 9, 10))
			switch name {
			case "queue only":
				rec = GateRecord{}
			case "no before admission":
				rec.Batches = rec.Batches[1:]
			case "no after admission":
				rec.Batches = rec.Batches[:2]
			case "no stretch":
				rec.Stretches = nil
			case "activity outside interval":
				rec.Stretches[0] = gateSelfStretch(1, GateProducerA, 8, 10)
				rec.Batches = []embedgate.BatchRecord{rec.Batches[0], rec.Batches[2]}
			}
			err := CheckGateMessageWindow(rec, gateSelfAt(3), gateSelfAt(7))
			if (err == nil) != (name == "active producers") {
				t.Fatalf("activity err=%v", err)
			}
		})
	}
}

func TestGateTopicMeasurementWindowKeepsDrainBoundaryRequests(t *testing.T) {
	for _, violating := range []bool{false, true} {
		t.Run(fmt.Sprintf("violating=%t", violating), func(t *testing.T) {
			rec := gateSelfRecord([]GateStretch{gateSelfStretch(1, GateProducerA, 0, 12)}, gateSelfWork(1, 1, 1, 7), gateSelfMsg(2, 4, 7, 8))
			if violating {
				rec.Batches = []embedgate.BatchRecord{gateSelfWork(1, 1, 1, 7), gateSelfWork(2, 4, 7, 9), gateSelfMsg(3, 4, 9, 10)}
			}
			window, _, err := GateTopicMeasurementWindow(rec, gateSelfAt(5))
			if err != nil || len(window.Batches) != len(rec.Batches) {
				t.Fatalf("drain straddlers lost: %+v err=%v", window, err)
			}
			if window.Batches[len(window.Batches)-1].Completed != rec.Batches[len(rec.Batches)-1].Completed {
				t.Fatal("boundary completion clipped")
			}
			violations := GateWaitBehindViolations(window)
			if (len(violations) > 0) != violating {
				t.Fatalf("boundary wait violations=%v", violations)
			}
		})
	}
}

// TestGateChecks_ConformingAndViolating pins every check: a conforming
// record yields nothing, and a violating one yields exactly the listed
// violations, in order, each containing its listed text.
func TestGateChecks_ConformingAndViolating(t *testing.T) {
	stretchA := func(start, end int) []GateStretch {
		return []GateStretch{gateSelfStretch(1, GateProducerA, start, end)}
	}
	nameA := fmt.Sprintf("stretch 1 of %s", GateProducerA)
	nameB := fmt.Sprintf("stretch 2 of %s", GateProducerB)
	at := func(s int) string { return gateSelfAt(s).Format(time.RFC3339Nano) }

	type gateCase struct {
		name string
		rec  GateRecord
		want []string // empty: conforming
	}
	checks := []struct {
		name  string
		check GateCheck
		cases []gateCase
	}{
		{"alternation", GateAlternationViolations, []gateCase{
			{
				name: "conforming: a message batch after each Topic-side batch, backlog as the last stretch ends",
				rec: gateSelfRecord(stretchA(0, 5),
					gateSelfWork(1, 0, 0, 2), gateSelfMsg(2, 1, 2, 3), gateSelfWork(3, 1, 3, 4), gateSelfBacklog(4, 2, 5, 6)),
			},
			{
				name: "violating: three Topic-side batches in a row under an open stretch",
				rec: gateSelfRecord(stretchA(0, 9),
					gateSelfWork(1, 0, 0, 1), gateSelfWork(2, 0, 1, 2), gateSelfBacklog(3, 0, 2, 3)),
				want: []string{
					"topic_work batch 2 admitted right after topic_work batch 1 while message work waited (" + nameA + ")",
					"backlog batch 3 admitted right after topic_work batch 2 while message work waited (" + nameA + ")",
				},
			},
			{
				name: "violating: two Topic-side batches in a row while a message batch waits",
				rec:  gateSelfRecord(nil, gateSelfWork(1, 0, 0, 2), gateSelfBacklog(2, 0, 2, 4), gateSelfMsg(3, 1, 4, 5)),
				want: []string{"backlog batch 2 admitted right after topic_work batch 1 while message work waited (message batch 3 waiting)"},
			},
		}},
		{"topic-side flight", GateTopicFlightViolations, []gateCase{
			{
				name: "conforming: concurrent message batches, Topic work as they drain, messages at its completion",
				rec: gateSelfRecord(nil,
					gateSelfMsg(1, 0, 0, 2), gateSelfMsg(2, 0, 1, 3), gateSelfWork(3, 1, 3, 5), gateSelfMsg(4, 4, 5, 6)),
			},
			{
				name: "violating: a message batch and a backlog batch admitted during a Topic work flight",
				rec:  gateSelfRecord(nil, gateSelfWork(1, 0, 0, 3), gateSelfMsg(2, 1, 1, 4), gateSelfBacklog(3, 2, 2, 5)),
				want: []string{
					"message batch 2 admitted at " + at(1) + " while topic_work batch 1 was in flight",
					"backlog batch 3 admitted at " + at(2) + " while topic_work batch 1 was in flight",
					"backlog batch 3 admitted at " + at(2) + " while message batch 2 was in flight",
				},
			},
			{
				name: "violating: a message batch admitted while a backlog batch is still in flight in a snapshot",
				rec:  gateSelfRecord(nil, gateSelfBacklog(1, 0, 0, gateSelfOpen), gateSelfMsg(2, 1, 1, 2)),
				want: []string{"message batch 2 admitted at " + at(1) + " while backlog batch 1 was in flight"},
			},
		}},
		{"wait behind Topic work", GateWaitBehindViolations, []gateCase{
			{
				name: "conforming: behind one Topic-side batch each, drain time aside",
				rec: gateSelfRecord(nil,
					gateSelfMsg(1, 0, 0, 2), gateSelfWork(2, 1, 2, 5), gateSelfMsg(3, 1, 5, 6),
					gateSelfBacklog(4, 6, 6, 8), gateSelfMsg(5, 7, 8, 9)),
			},
			{
				name: "violating: one message batch behind two Topic-side batches",
				rec:  gateSelfRecord(nil, gateSelfWork(1, 0, 0, 2), gateSelfBacklog(2, 0, 2, 4), gateSelfMsg(3, 1, 4, 5)),
				want: []string{"message batch 3 waited behind 2 Topic-side batches (topic_work batch 1, backlog batch 2)"},
			},
			{
				name: "violating: a message batch not admitted when the Topic-side batch it waited behind completed",
				rec:  gateSelfRecord(nil, gateSelfWork(1, 0, 0, 2), gateSelfMsg(2, 1, 3, 4)),
				want: []string{"message batch 2 waited behind topic_work batch 1 but was admitted at " + at(3) + ", not at its completion (" + at(2) + ")"},
			},
		}},
		{"message share", GateMessageShareViolations, []gateCase{
			{
				name: "conforming: a message batch held while its turn drains ahead of Topic work",
				rec: gateSelfRecord(nil,
					gateSelfMsg(1, 0, 0, 2), gateSelfWork(2, 1, 2, 3), gateSelfMsg(3, 1, 3, 4), gateSelfMsg(4, 5, 5, 6)),
			},
			{
				name: "conforming: a record whose start was dropped makes no turn claim",
				rec:  gateSelfRecord(nil, gateSelfMsg(5, 1, 3, 4)),
			},
			{
				name: "violating: two Topic-side admissions during one message batch's wait, which began with an empty turn",
				rec:  gateSelfRecord(nil, gateSelfWork(1, 0, 2, 3), gateSelfBacklog(2, 0, 3, 4), gateSelfMsg(3, 1, 4, 5)),
				want: []string{
					"while message batch 3 waited, 2 Topic-side batches were admitted (topic_work batch 1, backlog batch 2)",
					"message batch 3 reached the gate at " + at(1) + " with no Topic-side batch in flight and an empty turn, but was admitted only at " + at(4),
				},
			},
			{
				name: "violating: a message batch held after a Topic-side completion reset the turn",
				rec:  gateSelfRecord(nil, gateSelfWork(1, 0, 0, 1), gateSelfMsg(2, 2, 3, 4)),
				want: []string{"message batch 2 reached the gate at " + at(2) + " with no Topic-side batch in flight and an empty turn, but was admitted only at " + at(3)},
			},
		}},
		{"backlog admission", GateBacklogViolations, []gateCase{
			{
				name: "conforming: admitted as the last stretch ends after the turn drained",
				rec:  gateSelfRecord(stretchA(0, 2), gateSelfMsg(1, 0, 0, 1), gateSelfBacklog(2, 1, 2, 3)),
			},
			{
				name: "violating: admitted while a stretch is open",
				rec:  gateSelfRecord(stretchA(0, 5), gateSelfBacklog(1, 1, 1, 2)),
				want: []string{"backlog batch 1 admitted at " + at(1) + " while message work waited (" + nameA + ")"},
			},
			{
				name: "violating: admitted while Topic work waits",
				rec:  gateSelfRecord(nil, gateSelfBacklog(1, 2, 4, 5), gateSelfWork(2, 3, 5, 6)),
				want: []string{"backlog batch 1 admitted at " + at(4) + " while topic_work batch 2 waited"},
			},
			{
				name: "violating: admitted while a message batch is in flight",
				rec:  gateSelfRecord(nil, gateSelfMsg(1, 0, 0, 3), gateSelfBacklog(2, 1, 2, 4)),
				want: []string{"backlog batch 2 admitted at " + at(2) + " while message batch 1 was in flight"},
			},
		}},
		{"no Topic work", GateNoTopicViolations, []gateCase{
			{
				name: "conforming: overlapping stretches and message batches admitted at once",
				rec: gateSelfRecord(
					[]GateStretch{gateSelfStretch(1, GateProducerA, 0, 2), gateSelfStretch(2, GateProducerB, 1, 3)},
					gateSelfMsg(1, 0, 0, 2), gateSelfMsg(2, 1, 1, 3)),
			},
			{
				name: "violating: a Topic-side batch, a gate wait and a stretch never ended",
				rec: gateSelfRecord(
					[]GateStretch{gateSelfStretch(1, GateProducerA, 0, 4), gateSelfStretch(2, GateProducerB, 1, gateSelfOpen)},
					gateSelfWork(1, 0, 0, 1), gateSelfMsg(2, 0, 1, 2)),
				want: []string{
					"topic_work batch 1 in a run with no Topic-side work",
					"message batch 2 waited 1s at the gate",
					nameB + " never ended",
				},
			},
		}},
	}
	for _, c := range checks {
		t.Run(c.name, func(t *testing.T) {
			for _, tc := range c.cases {
				t.Run(tc.name, func(t *testing.T) {
					got := c.check(tc.rec)
					if len(got) != len(tc.want) {
						t.Fatalf("got %d violations, want %d:\n got: %q\nwant: %q", len(got), len(tc.want), got, tc.want)
					}
					for i, w := range tc.want {
						if !strings.Contains(got[i], w) {
							t.Errorf("violation %d = %q; want it to contain %q", i, got[i], w)
						}
					}
				})
			}
		})
	}
}

// TestGateWaitBehindTopic pins the wait computation: only the time a
// Topic-side batch was in flight during the gate wait counts.
func TestGateWaitBehindTopic(t *testing.T) {
	drain := gateSelfRecord(nil,
		gateSelfMsg(1, 0, 0, 2), gateSelfWork(2, 1, 2, 5), gateSelfMsg(3, 1, 5, 6),
		gateSelfBacklog(4, 6, 6, 8), gateSelfMsg(5, 7, 8, 9))
	snapshot := gateSelfRecord(nil, gateSelfWork(1, 0, 0, gateSelfOpen), gateSelfMsg(2, 1, 3, gateSelfOpen))
	cases := []struct {
		name string
		rec  GateRecord
		seq  uint64
		want time.Duration
	}{
		{"admitted at once", drain, 1, 0},
		{"drain of the turn excluded, Topic work flight counted", drain, 3, 3 * time.Second},
		{"reached during a backlog flight: the rest of that flight", drain, 5, time.Second},
		{"a Topic-side batch has no wait behind Topic work", drain, 2, 0},
		{"a flight still open counts up to the admission", snapshot, 2, 2 * time.Second},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var m embedgate.BatchRecord
			for _, b := range c.rec.Batches {
				if b.Seq == c.seq {
					m = b
				}
			}
			if got := GateWaitBehindTopic(c.rec, m); got != c.want {
				t.Errorf("GateWaitBehindTopic(batch %d) = %s; want %s", c.seq, got, c.want)
			}
		})
	}
}

// writeSampleGateLog runs a real gate through every kind of batch and
// stretch edge, with its log in a test-owned file, and returns the gate
// and the log's path once every batch has completed. A stretch of
// GateProducerB is left open.
func writeSampleGateLog(t *testing.T) (*embedgate.Gate, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "embed-gate.log")
	sink := embedgate.NewLogSink(path)
	g := embedgate.New(embedgate.Options{Log: sink})
	ctx := context.Background()
	admit := func(kind embedgate.Kind) {
		s := SubmitGateBatch(ctx, g, kind, GateInputs(kind))
		s.WaitReturned(t)
		s.Complete(t)
	}
	a := g.StartStretch(GateProducerA)
	admit(embedgate.KindMessage)
	admit(embedgate.KindTopicWork) // the turn holds a batch: admitted under an open stretch
	a.End()
	admit(embedgate.KindBacklog)
	g.StartStretch(GateProducerB)
	if err := sink.Close(); err != nil {
		t.Fatalf("closing the gate log: %v", err)
	}
	return g, path
}

// TestReadGateLog_MatchesInProcessRecord: on a well-formed log of a run
// whose batches have all completed, the log reader returns exactly what
// the in-process reader does.
func TestReadGateLog_MatchesInProcessRecord(t *testing.T) {
	g, path := writeSampleGateLog(t)
	inProcess := ReadGateRecord(t, g)
	fromLog, err := ReadGateLogFile(path)
	if err != nil {
		t.Fatalf("ReadGateLogFile: %v", err)
	}
	if len(inProcess.Batches) != 3 || len(inProcess.Stretches) != 2 || !inProcess.Stretches[1].Open() {
		t.Fatalf("sample run recorded %d batches and %d stretches (want 3 and 2, the second open): %+v",
			len(inProcess.Batches), len(inProcess.Stretches), inProcess)
	}
	if !reflect.DeepEqual(fromLog, inProcess) {
		t.Errorf("log reader and in-process reader differ:\n log: %+v\n mem: %+v", fromLog, inProcess)
	}
}

// TestReadGateLog_RefusesMalformed: every damaged form of a well-formed
// log is an error, never a silently shorter record.
func TestReadGateLog_RefusesMalformed(t *testing.T) {
	_, path := writeSampleGateLog(t)
	good, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the sample log: %v", err)
	}
	if _, err := ReadGateLog(bytes.NewReader(good)); err != nil {
		t.Fatalf("the sample log itself is refused: %v", err)
	}
	var batchLine, stretchLine []byte
	for _, raw := range bytes.SplitAfter(good, []byte("\n")) {
		l, err := embedgate.DecodeLine(raw)
		if err != nil {
			continue
		}
		if l.Batch != nil && batchLine == nil {
			batchLine = raw
		}
		if l.Stretch != nil && stretchLine == nil {
			stretchLine = raw
		}
	}
	if batchLine == nil || stretchLine == nil {
		t.Fatalf("the sample log lacks a batch line or a stretch line")
	}
	join := func(parts ...[]byte) []byte { return bytes.Join(parts, nil) }
	cases := []struct {
		name    string
		data    []byte
		wantErr string
	}{
		{"final line truncated", good[:len(good)-1], "truncated"},
		{"line cut mid-object", join(stretchLine[:len(stretchLine)/2], []byte("\n"), good), "log line 1"},
		{"unparsable line appended", join(good, []byte("not a gate log line\n")), "log line"},
		{"empty line appended", join(good, []byte("\n")), "log line"},
		{"batch line repeated", join(good, batchLine), "appears twice"},
		{"stretch edge repeated", join(good, stretchLine), "edge twice"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec, err := ReadGateLog(bytes.NewReader(c.data))
			if err == nil {
				t.Fatalf("ReadGateLog accepted a malformed log: %+v", rec)
			}
			if !strings.Contains(err.Error(), c.wantErr) {
				t.Errorf("ReadGateLog error = %v; want it to contain %q", err, c.wantErr)
			}
		})
	}
	t.Run("missing file", func(t *testing.T) {
		if _, err := ReadGateLogFile(filepath.Join(t.TempDir(), "absent.log")); err == nil {
			t.Fatalf("ReadGateLogFile accepted a missing file")
		}
	})
}

func TestGateTopicInputBound(t *testing.T) {
	for _, kind := range []embedgate.Kind{embedgate.KindTopicWork, embedgate.KindBacklog} {
		t.Run(string(kind), func(t *testing.T) {
			for _, over := range []bool{false, true} {
				t.Run(fmt.Sprint(over), func(t *testing.T) {
					b := gateSelfWork(7, 0, 1, 2)
					b.Kind = kind
					b.Inputs = worker.TopicEmbedMaxInputs
					if over {
						b.Inputs++
					}
					got := GateTopicInputViolations(gateSelfRecord(nil, b))
					if !over && len(got) != 0 {
						t.Fatal(got)
					}
					if over && (len(got) != 1 || !strings.Contains(got[0], "batch 7")) {
						t.Fatalf("violations=%v", got)
					}
				})
			}
		})
	}
}
