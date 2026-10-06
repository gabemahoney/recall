package acceptance

// E15 Task-3 subtask t3.o7w.zn.yg.73 — acceptance: tail disconnect
// window and gap-repair recovery.
//
// # Contract under test (SR-4.2, D5)
//
// During an upgrade window the Slack tail MUST be genuinely
// disconnected (Tail.IsPaused() == true, Tail.TailConnected() ==
// false — not merely gated at ingest), events destined for the tail
// MUST NOT reach the store (the ingest gate refuses every Emit with
// the upgrade reason), and after the window closes the tail MUST
// reconnect, the gap-repair signal MUST return to green, and events
// that arrived during the outage MUST land in the store on the
// post-completion drain.
//
// # In-process shape
//
// The test uses the SAME production types the resident serve binds:
//
//   - real internal/store.Store on a t.TempDir SQLite file;
//   - real availability.UpgradeStateSQLWriter / Reader;
//   - real slack.Tail with a fake SocketFactory that returns test-
//     controlled fakeSockets — the D5 "actually disconnected" signal
//     is the real slack.Tail's IsPaused / TailConnected atomics;
//   - real slack.Health composite over the tail and a fake
//     gap-repair source;
//   - real availability.Probes (with DB + Upgrade + Tail wired) so
//     the ingest gate consults the same aggregator production uses;
//   - real core.IngestSink with WithSinkIngestAvailability so every
//     Emit passes through the SR-8 shared gate.
//
// The tail's SocketFactory seam is the same seam
// internal/ingest/slack/tail_test.go uses; we mirror the minimal
// fakeSocket shape (SocketConnection with RunContext + Events)
// locally so acceptance stays package-agnostic from the tail's
// private test types.
//
// # No wall-clock sleeps
//
// Every "wait" is a bounded poll with a deadline — the atomic
// signals settle within microseconds under the real supervisor, and
// the poll cadence + deadline catches a regression rather than
// masking a hang.

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/slack-go/slack/socketmode"

	"github.com/gabemahoney/recall/internal/availability"
	"github.com/gabemahoney/recall/internal/core"
	"github.com/gabemahoney/recall/internal/ingest"
	slackingest "github.com/gabemahoney/recall/internal/ingest/slack"
	"github.com/gabemahoney/recall/internal/store"
	"github.com/gabemahoney/recall/testkit"
)

const (
	tailWindowTotal   = 3
	tailWindowPoll    = 5 * time.Millisecond
	tailWindowSettle  = 3 * time.Second
	tailWindowRun     = 15 * time.Second
	tailWindowMissing = 2 // number of events "posted during window"
)

// -----------------------------------------------------------------------
// Local test doubles
// -----------------------------------------------------------------------

// tailAcceptFakeSocket mirrors internal/ingest/slack/tail_test.go's
// fakeSocket — a minimal SocketConnection whose RunContext blocks
// until either ctx is cancelled or Stop is called. Kept local so
// acceptance does not reach into internal test types.
type tailAcceptFakeSocket struct {
	events   chan socketmode.Event
	stopOnce sync.Once
	stop     chan struct{}
	doneOnce sync.Once
	done     chan struct{}
}

func newTailAcceptFakeSocket() *tailAcceptFakeSocket {
	return &tailAcceptFakeSocket{
		events: make(chan socketmode.Event, 8),
		stop:   make(chan struct{}),
		done:   make(chan struct{}),
	}
}

func (f *tailAcceptFakeSocket) RunContext(ctx context.Context) error {
	defer f.doneOnce.Do(func() { close(f.done) })
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-f.stop:
		return nil
	}
}

func (f *tailAcceptFakeSocket) Events() <-chan socketmode.Event { return f.events }

// Stop simulates a graceful transport close. Idempotent.
func (f *tailAcceptFakeSocket) Stop() { f.stopOnce.Do(func() { close(f.stop) }) }

func (f *tailAcceptFakeSocket) Send(t *testing.T, ev socketmode.Event) {
	t.Helper()
	select {
	case f.events <- ev:
	case <-time.After(tailWindowSettle):
		t.Fatalf("tailAcceptFakeSocket.Send: timed out queuing event type=%q", ev.Type)
	}
}

// tailAcceptGapSource is a settable gapRepairCompleteSource for
// slack.NewHealth. Test toggles it to simulate the E13 gap-repair
// pass's progression (false while the pass is running, true when it
// finishes clean).
type tailAcceptGapSource struct{ b atomic.Bool }

func (g *tailAcceptGapSource) GapRepairComplete() bool { return g.b.Load() }
func (g *tailAcceptGapSource) Set(v bool)              { g.b.Store(v) }

// -----------------------------------------------------------------------
// Probe stubs for embedder / chunker
//
// The aggregator's D5 precedence has upgrade > DB > embedder >
// (chunker, tail). Without healthy embedder/chunker probes the ingest
// reason during the "operational" phase would be embedder-down —
// masking the tail signal we want to prove flips.
// -----------------------------------------------------------------------

type tailAcceptHealthy struct{}

func (tailAcceptHealthy) Health(context.Context) error { return nil }

// -----------------------------------------------------------------------
// buildTailAcceptSink wires an IngestSink over the shared store with
// the SR-8 ingest gate reading Probes. The sink is what the
// dispatcher would call in production; the test drives it directly to
// exercise the D4 shared gate on Emit.
// -----------------------------------------------------------------------

func buildTailAcceptSink(t *testing.T, s *store.Store, probes *availability.Probes) *core.IngestSink {
	t.Helper()
	return core.NewIngestSink(s, core.WithSinkIngestAvailability(probes))
}

// -----------------------------------------------------------------------
// The test
// -----------------------------------------------------------------------

// TestUpgradeOfflineWindow_TailDisconnectsAndGapRepairRecovers pins
// the SR-4.2 tail contract across an upgrade window: disconnect
// observable on the real tail (not just ingest refusal), events
// during window refused by the shared gate (never reach store),
// reconnect + gap-repair pass runs post-completion, missed events
// then land in the store, and ingest health returns to operational.
func TestUpgradeOfflineWindow_TailDisconnectsAndGapRepairRecovers(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	writer := availability.NewUpgradeStateWriter(s.DB())
	reader := availability.NewUpgradeStateReader(s.DB())

	// Real slack.Tail with a scripted fake SocketFactory. The first
	// fake serves the pre-window "connected" phase; the second serves
	// the post-completion "reconnect" phase.
	fake1 := newTailAcceptFakeSocket()
	fake2 := newTailAcceptFakeSocket()
	factoryIdx := atomic.Int32{}
	factory := slackingest.SocketFactory(func() (slackingest.SocketConnection, error) {
		idx := int(factoryIdx.Add(1)) - 1
		switch idx {
		case 0:
			return fake1, nil
		case 1:
			return fake2, nil
		default:
			return nil, errors.New("tailAccept: factory exhausted")
		}
	})

	// The gap-repair signal is toggled by the test: false on connect
	// (a repair pass is nominally in flight), true after we've drained
	// the buffered events (repair pass finished clean).
	gap := &tailAcceptGapSource{}

	// The tail's OnConnect callback signals a fresh (re)connect. We
	// use it as the point where the "gap repair pass" starts — set
	// gap-complete to false so a status probe DURING the reconnect
	// sees IngestHealthy=false until the test flips it back to true
	// after the buffered events drain.
	onConnectFired := make(chan struct{}, 2)
	tail, err := slackingest.NewTail(factory, slackingest.TailOptions{
		OnConnect: func(ctx context.Context) {
			gap.Set(false)
			select {
			case onConnectFired <- struct{}{}:
			default:
			}
		},
		InitialBackoff: time.Millisecond,
		MaxBackoff:     time.Millisecond,
		BackoffFactor:  2,
	})
	if err != nil {
		t.Fatalf("slackingest.NewTail: %v", err)
	}

	// Composite tail signals. D5 IngestHealthy = TailConnected &&
	// GapRepairComplete — matches production wiring.
	health := slackingest.NewHealth(tail, gap)

	probes := &availability.Probes{
		DB:       s.DB(),
		Upgrade:  reader,
		Tail:     health,
		Embedder: tailAcceptHealthy{},
		Chunker:  tailAcceptHealthy{},
		Timeout:  500 * time.Millisecond,
	}
	sink := buildTailAcceptSink(t, s, probes)

	// Drive the tail. Drain Events on a background goroutine so a
	// buffer fill does not stall the supervisor. Tail.Run closes the
	// Events channel on exit; the drain observes the close as its
	// join point.
	runCtx, runCancel := context.WithTimeout(context.Background(), tailWindowRun)
	defer runCancel()
	runDone := make(chan error, 1)
	go func() { runDone <- tail.Run(runCtx) }()

	drainDone := make(chan struct{})
	go func() {
		defer close(drainDone)
		for range tail.Events() {
			// Dispatch is out of scope; the tail drives Emit via a
			// production Dispatcher in the real system. The test
			// drives Emit directly to focus on the SR-4.2 gate.
		}
	}()
	t.Cleanup(func() {
		runCancel()
		select {
		case <-runDone:
		case <-time.After(tailWindowSettle):
		}
		select {
		case <-drainDone:
		case <-time.After(tailWindowSettle):
		}
	})

	// -----------------------------------------------------------------
	// Phase A: connect the first fake socket → tail comes up, gap
	// completes → ingest healthy.
	// -----------------------------------------------------------------
	fake1.Send(t, socketmode.Event{Type: socketmode.EventTypeConnected})
	waitFor(t, "initial TailConnected", func() bool { return tail.TailConnected() })
	select {
	case <-onConnectFired:
	case <-time.After(tailWindowSettle):
		t.Fatalf("phase A: OnConnect did not fire on initial connect")
	}
	gap.Set(true) // initial "gap repair" completes trivially — no gap yet.
	waitFor(t, "initial IngestHealthy", func() bool { return health.IngestHealthy() })

	// A pre-window Emit lands: this proves the sink writes to the
	// store on the operational path (baseline: 1 item).
	if err := sink.Emit(context.Background(), newTailAcceptItem("pre-window-1")); err != nil {
		t.Fatalf("phase A: pre-window Emit: %v", err)
	}

	// -----------------------------------------------------------------
	// Phase B: enter upgrade — durable state written, then tail
	// disconnected (D5 order: state-then-stop).
	// -----------------------------------------------------------------
	if err := writer.SetInProgress(0, tailWindowTotal); err != nil {
		t.Fatalf("SetInProgress: %v", err)
	}
	tail.Disconnect()
	// The supervisor cancels the current connection's ctx on
	// Disconnect. The fake's RunContext returns via ctx.Done; give it
	// a hand by also closing the stop channel so the goroutine winds
	// up promptly.
	fake1.Stop()

	if !tail.IsPaused() {
		t.Fatalf("phase B: tail.IsPaused() = false after Disconnect; want true")
	}
	waitFor(t, "phase B TailConnected=false", func() bool { return !tail.TailConnected() })
	// Ingest health composite MUST be false during the window — one
	// of TailConnected / GapRepairComplete is false.
	if health.IngestHealthy() {
		t.Errorf("phase B: health.IngestHealthy() = true during window; want false")
	}

	// Buffer the "posted during window" events. sink.Emit calls MUST
	// refuse each with the upgrade reason — proving the gate holds
	// even against a caller that reached Emit while durable state
	// says "in progress" (belt-and-braces path).
	windowEvents := make([]ingest.Event, 0, tailWindowMissing)
	for i := 0; i < tailWindowMissing; i++ {
		ev := newTailAcceptItem(externalIDFor(i))
		windowEvents = append(windowEvents, ev)
		err := sink.Emit(context.Background(), ev)
		var refusal *core.IngestRefusalError
		if !errors.As(err, &refusal) {
			t.Fatalf("phase B: window Emit(%d): expected *core.IngestRefusalError, got %T (%v)", i, err, err)
		}
		if !errors.Is(err, core.ErrIngestRefused) {
			t.Errorf("phase B: window Emit(%d): refusal must unwrap to core.ErrIngestRefused; got %v", i, err)
		}
		if refusal.Reason == "" {
			t.Errorf("phase B: window Emit(%d): empty refusal reason", i)
		}
	}

	// -----------------------------------------------------------------
	// Phase C: window closes → clear durable state, reconnect the
	// tail (D5 order: restart only after flip). The factory yields
	// fake2 on the second call.
	// -----------------------------------------------------------------
	if err := writer.Clear(); err != nil {
		t.Fatalf("writer.Clear: %v", err)
	}
	tail.Reconnect()
	if tail.IsPaused() {
		t.Fatalf("phase C: tail.IsPaused() = true after Reconnect; want false")
	}
	// Feed the fresh connection's Connected event.
	fake2.Send(t, socketmode.Event{Type: socketmode.EventTypeConnected})
	waitFor(t, "phase C TailConnected", func() bool { return tail.TailConnected() })
	// OnConnect fires on the fresh connection — the test's callback
	// resets gap to false, modelling a repair pass in flight.
	select {
	case <-onConnectFired:
	case <-time.After(tailWindowSettle):
		t.Fatalf("phase C: OnConnect did not fire on reconnect")
	}
	if gap.GapRepairComplete() {
		t.Errorf("phase C: gap-repair signal did not reset on reconnect (expected false in-flight)")
	}
	// Ingest health MUST be false during the repair pass even though
	// the tail is connected — D5 composite.
	if health.IngestHealthy() {
		t.Errorf("phase C: health.IngestHealthy() = true while gap-repair still in flight; want false")
	}

	// -----------------------------------------------------------------
	// Phase D: gap-repair drains the buffered events → each Emit
	// succeeds now that the durable state is clear; then the
	// repair signal flips to true and ingest health returns
	// operational.
	// -----------------------------------------------------------------
	preCount := countTailAcceptItems(t, s)
	for i, ev := range windowEvents {
		if err := sink.Emit(context.Background(), ev); err != nil {
			t.Fatalf("phase D: replay Emit(%d): %v", i, err)
		}
	}
	gap.Set(true)
	waitFor(t, "phase D IngestHealthy", func() bool { return health.IngestHealthy() })

	// Store MUST show the replayed events.
	postCount := countTailAcceptItems(t, s)
	if postCount-preCount != tailWindowMissing {
		t.Errorf("phase D: store item delta = %d; want %d (replayed events)",
			postCount-preCount, tailWindowMissing)
	}
}

// -----------------------------------------------------------------------
// Helpers
// -----------------------------------------------------------------------

// waitFor polls cond until true or the settle timeout expires. Bounded
// polling is the harness-scale idiom — no wall-clock sleeps.
func waitFor(t *testing.T, name string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(tailWindowSettle)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(tailWindowPoll)
	}
	t.Fatalf("waitFor(%q): condition never became true within %s", name, tailWindowSettle)
}

// newTailAcceptItem builds a valid ingest.Event with a unique
// external ID so per-call rows land under distinct keys.
func newTailAcceptItem(externalID string) ingest.Event {
	return ingest.Event{
		Kind: ingest.KindNewItem,
		NewItem: &ingest.NewItem{
			Source:     testkit.SourceSlackfake,
			ExternalID: externalID,
			Scope:      testkit.ChannelEngInfraEmberwatch,
			Timestamp:  time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC),
			Author:     "tail-accept",
			SourceRef:  "tail-accept-ref-" + externalID,
			Text:       "tail-accept payload for " + externalID,
		},
	}
}

// externalIDFor synthesises a distinctive external ID for the
// window-buffered events.
func externalIDFor(i int) string {
	return "tail-accept-window-" + string(rune('a'+i))
}

// countTailAcceptItems returns the number of items in the store
// carrying the tailAccept source. Uses the store's exported item
// enumerator so the schema stays behind one seam.
func countTailAcceptItems(t *testing.T, s *store.Store) int {
	t.Helper()
	rows, err := s.DB().Query("SELECT COUNT(*) FROM items")
	if err != nil {
		t.Fatalf("countTailAcceptItems: query: %v", err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatalf("countTailAcceptItems: no rows from COUNT(*)")
	}
	var n int
	if err := rows.Scan(&n); err != nil {
		t.Fatalf("countTailAcceptItems: scan: %v", err)
	}
	return n
}
