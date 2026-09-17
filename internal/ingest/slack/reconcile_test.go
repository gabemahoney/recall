package slack

// Tests: downtime reconciler (ticket t3.o7w.jy.it.on).
//
// # Scope
//
// reconcile.go diffs a refetched history window against the store's
// current view of a channel and emits new / edit / delete events
// through the same Dispatcher the live tail uses. The tests below
// drive a real *Reconciler through the acceptance clauses:
//
//   - Text mismatch → one edit event, correct ExternalID, new content
//     (Edit.NewText).
//   - Identical text → no event (hash equality is the "quiet" signal).
//   - Stored ID missing from the fetched window → one delete event
//     whose ExternalID is composed on the original ts of the stored
//     row (proving the ts survives round-trip).
//   - Stored row outside the window → no spurious delete even if the
//     lister returns it (the reconciler double-guards the window).
//   - Unknown fetched ID → one new event.
//   - A test asserts that no HASH field is ever read from or written
//     to the DB by the reconciler — via reflection on the StoredItem
//     shape (the only DB-facing surface): no Hash / HashHex / etc.
//     field exists, so the schema cannot possibly leak one, and the
//     lister interface exposes only a List method (nothing to
//     read/write a hash column with).
//   - Window discipline: a mixed pass with new + edit + no-op + delete
//     produces exactly the right stats.
//   - Config / DM / lister-error / ctx-cancel guards.
//
// # No-literals discipline
//
// Fixture strings are `rec*`-prefixed constants at the top of the file,
// disjoint from the fix*/disp*/gap* families.
//
// # Wiring
//
// The Dispatcher the reconciler emits through is a real one built via
// buildDispatcher (dispatch_test.go), so a passing test proves the full
// dispatch pipeline (disallow, resolver, permalink, sink) runs for
// reconciler-shaped Classified values as well.

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	slackgo "github.com/slack-go/slack"

	"github.com/gabemahoney/recall/internal/ingest"
)

// ---------------------------------------------------------------------
// Reconciler-only fixture constants.
// ---------------------------------------------------------------------

const (
	// A channel ID owned by this file's cases. Disjoint from every
	// other test file's channel families.
	recChanID = "C0RECAAAA1"

	// Timestamps for the mixed-pass and window-discipline cases. Chosen
	// so:
	//   recTsInside* fall inside the [start, end] window under test;
	//   recTsOutsideBefore is strictly earlier than start;
	//   recTsOutsideAfter  is strictly later   than end.
	recTsInsideOld     = "1700000100.000100"
	recTsInsideMid     = "1700000200.000100"
	recTsInsideNew     = "1700000300.000100"
	recTsOutsideBefore = "1699999000.000100"
	recTsOutsideAfter  = "1700099999.000100"

	// Message texts. The mismatch case flips old→new; the identity case
	// re-uses the same text on both sides.
	recTextOriginal = "reconciler fixture body"
	recTextEdited   = "reconciler fixture body (edited)"
	recTextUnknown  = "reconciler fixture body for a new item"

	// Resolver-provided channel name. Distinct from every other test
	// file's name constant so a wire-crossing surfaces.
	recChanName = "reconciler-alpha"
)

// recWindowStart / recWindowEnd bracket the [start, end] window the
// window-discipline tests reason about. Values chosen so
// recTsInside* parse into (start, end) and the recTsOutside* pair falls
// strictly outside on each side.
var (
	recWindowStart = time.Unix(1_700_000_000, 0).UTC()
	recWindowEnd   = time.Unix(1_700_000_500, 0).UTC()
)

// ---------------------------------------------------------------------
// Fake StoredItemsLister — slice-backed, records call args so a test
// can prove windowStart / windowEnd propagate correctly.
// ---------------------------------------------------------------------

type recListerCall struct {
	source      string
	channelID   string
	windowStart time.Time
	windowEnd   time.Time
}

type fakeLister struct {
	mu    sync.Mutex
	items []StoredItem
	err   error
	calls []recListerCall
}

func newFakeLister(items ...StoredItem) *fakeLister {
	return &fakeLister{items: items}
}

func (f *fakeLister) withErr(err error) *fakeLister { f.err = err; return f }

func (f *fakeLister) List(ctx context.Context, source, channelID string, windowStart, windowEnd time.Time) ([]StoredItem, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, recListerCall{source, channelID, windowStart, windowEnd})
	if f.err != nil {
		return nil, f.err
	}
	// Return a defensive copy so a test that mutates the result cannot
	// poison a later assertion.
	out := make([]StoredItem, len(f.items))
	copy(out, f.items)
	return out, nil
}

// ---------------------------------------------------------------------
// Helpers.
// ---------------------------------------------------------------------

// buildReconciler wires a Reconciler that emits through a real
// Dispatcher (with a recordingSink and a fake resolver preloaded for
// recChanID). Returns the reconciler, the sink (to inspect emitted
// events), and the log buffer.
func buildReconciler(t *testing.T, lister StoredItemsLister) (*Reconciler, *recordingSink, *bytes.Buffer) {
	t.Helper()
	resolver := newFakeResolver().with(recChanID, recChanName, KindPublicChannel)
	log := &bytes.Buffer{}
	d, sink := buildDispatcher(t, resolver, nil, log)
	// Wire the SAME Permalinker instance the Dispatcher uses so a
	// gap-recovered new item lands with a byte-identical SourceRef to a
	// live-tail ingest. Matches production wiring per reconcile.go.
	r, err := NewReconciler(ReconcilerConfig{
		Dispatcher: d,
		Lister:     lister,
		Permalink:  NewPermalinker(fixWorkspaceBaseURL),
		LogSink:    log,
	})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	return r, sink, log
}

// recMsg builds a slack-go Web-API Message with only the fields the
// reconciler reads.
func recMsg(ts, text string) slackgo.Message {
	m := slackgo.Message{}
	m.Timestamp = ts
	m.Text = text
	m.Type = "message"
	m.User = fixUserID
	return m
}

// recStored builds a StoredItem for the given ts + text; Timestamp
// derived via parseTs so it round-trips exactly what the reconciler
// would compute.
func recStored(t *testing.T, ts, text string) StoredItem {
	t.Helper()
	tt, err := parseTs(ts)
	if err != nil {
		t.Fatalf("parseTs %q: %v", ts, err)
	}
	return StoredItem{
		ExternalID: ExternalID(recChanID, ts),
		Text:       text,
		Timestamp:  tt,
	}
}

// recChannel is the Channel value passed into Reconcile.
func recChannel() Channel {
	return Channel{ID: recChanID, Name: recChanName, Kind: KindPublicChannel}
}

// ---------------------------------------------------------------------
// TestReconciler_NewValidation
// ---------------------------------------------------------------------

func TestReconciler_NewValidation(t *testing.T) {
	t.Parallel()

	t.Run("nil Dispatcher → error", func(t *testing.T) {
		t.Parallel()
		_, err := NewReconciler(ReconcilerConfig{Lister: newFakeLister()})
		if err == nil {
			t.Fatalf("expected error for nil Dispatcher")
		}
	})
	t.Run("nil Lister → error", func(t *testing.T) {
		t.Parallel()
		resolver := newFakeResolver()
		d, _ := buildDispatcher(t, resolver, nil, nil)
		_, err := NewReconciler(ReconcilerConfig{Dispatcher: d})
		if err == nil {
			t.Fatalf("expected error for nil Lister")
		}
	})
}

// ---------------------------------------------------------------------
// TestReconciler_UnknownID_NewEvent — a fetched message whose external
// ID is absent from the store emits exactly one KindNewItem event
// carrying the right composite external ID and the fetched text.
// ---------------------------------------------------------------------

func TestReconciler_UnknownID_NewEvent(t *testing.T) {
	t.Parallel()

	lister := newFakeLister() // empty store view
	r, sink, _ := buildReconciler(t, lister)

	fetched := []slackgo.Message{recMsg(recTsInsideMid, recTextUnknown)}
	stats, err := r.Reconcile(context.Background(), recChannel(), fetched, recWindowStart, recWindowEnd)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if stats.New != 1 || stats.Edit != 0 || stats.Delete != 0 {
		t.Errorf("stats = %+v, want {New:1}", stats)
	}
	events := sink.snapshot()
	if len(events) != 1 {
		t.Fatalf("emitted events = %d, want 1", len(events))
	}
	ev := events[0]
	if ev.Kind != ingest.KindNewItem || ev.NewItem == nil {
		t.Fatalf("Kind=%q NewItem=%v; want KindNewItem", ev.Kind, ev.NewItem)
	}
	wantExt := ExternalID(recChanID, recTsInsideMid)
	if ev.NewItem.ExternalID != wantExt {
		t.Errorf("ExternalID = %q, want %q", ev.NewItem.ExternalID, wantExt)
	}
	if ev.NewItem.Text != recTextUnknown {
		t.Errorf("Text = %q, want %q", ev.NewItem.Text, recTextUnknown)
	}
}

// ---------------------------------------------------------------------
// TestReconciler_UnknownID_PermalinkPopulated — a reconciler-emitted
// ClassNew must carry the CONSTRUCTED permalink so a gap-recovered
// item stores an identical SourceRef / metadata.permalink to what a
// live-tail ingest would have produced (PM must-fix).
//
// The dispatcher's Permalinker constructs URLs via BuildPermalink; the
// reconciler wires the SAME Permalinker (see buildReconciler above),
// so the exact expected URL is BuildPermalink(fixWorkspaceBaseURL,
// recChanID, ts). We assert:
//   - NewItem.SourceRef == expected URL (non-empty).
//   - metadata.permalink == expected URL (goes through the real
//     dispatch pipeline).
//   - A reconciler with NIL Permalink still emits, but SourceRef is
//     empty (graceful-absence rule, matches mapping.go).
// ---------------------------------------------------------------------

func TestReconciler_UnknownID_PermalinkPopulated(t *testing.T) {
	t.Parallel()

	lister := newFakeLister()
	r, sink, _ := buildReconciler(t, lister)

	fetched := []slackgo.Message{recMsg(recTsInsideMid, recTextUnknown)}
	stats, err := r.Reconcile(context.Background(), recChannel(), fetched, recWindowStart, recWindowEnd)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if stats.New != 1 {
		t.Fatalf("stats.New = %d, want 1", stats.New)
	}
	events := sink.snapshot()
	if len(events) != 1 || events[0].NewItem == nil {
		t.Fatalf("events = %+v, want 1 NewItem", events)
	}
	item := events[0].NewItem
	wantURL := BuildPermalink(fixWorkspaceBaseURL, recChanID, recTsInsideMid)
	if wantURL == "" {
		t.Fatalf("BuildPermalink returned empty; test-fixture bug")
	}
	if item.SourceRef != wantURL {
		t.Errorf("SourceRef = %q, want %q (constructed permalink)", item.SourceRef, wantURL)
	}
	meta := mustParseMeta(t, item.MetadataJSON)
	if got := meta["permalink"]; got != wantURL {
		t.Errorf("metadata.permalink = %v, want %q", got, wantURL)
	}
}

// TestReconciler_NilPermalinker_EmitsWithEmptyRef — nil Permalinker is
// legal per the config docstring; the emission still happens and the
// SourceRef is empty (graceful-absence, matching mapping.go).
func TestReconciler_NilPermalinker_EmitsWithEmptyRef(t *testing.T) {
	t.Parallel()

	resolver := newFakeResolver().with(recChanID, recChanName, KindPublicChannel)
	log := &bytes.Buffer{}
	d, sink := buildDispatcher(t, resolver, nil, log)
	lister := newFakeLister()
	// Explicitly omit Permalink from the config.
	r, err := NewReconciler(ReconcilerConfig{Dispatcher: d, Lister: lister, LogSink: log})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	fetched := []slackgo.Message{recMsg(recTsInsideMid, recTextUnknown)}
	if _, err := r.Reconcile(context.Background(), recChannel(), fetched, recWindowStart, recWindowEnd); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	events := sink.snapshot()
	if len(events) != 1 || events[0].NewItem == nil {
		t.Fatalf("events = %+v, want 1 NewItem", events)
	}
	if events[0].NewItem.SourceRef != "" {
		t.Errorf("SourceRef = %q, want empty (nil Permalinker)", events[0].NewItem.SourceRef)
	}
}

// ---------------------------------------------------------------------
// TestReconciler_HashMismatch_EditEvent — a known external ID whose
// stored text hashes to a different value than the fetched text emits
// exactly one KindEdit event with the ORIGINAL external ID and the
// NEW text.
// ---------------------------------------------------------------------

func TestReconciler_HashMismatch_EditEvent(t *testing.T) {
	t.Parallel()

	stored := recStored(t, recTsInsideMid, recTextOriginal)
	lister := newFakeLister(stored)
	r, sink, _ := buildReconciler(t, lister)

	fetched := []slackgo.Message{recMsg(recTsInsideMid, recTextEdited)}
	stats, err := r.Reconcile(context.Background(), recChannel(), fetched, recWindowStart, recWindowEnd)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if stats.Edit != 1 || stats.New != 0 || stats.Delete != 0 {
		t.Errorf("stats = %+v, want {Edit:1}", stats)
	}
	events := sink.snapshot()
	if len(events) != 1 {
		t.Fatalf("emitted events = %d, want 1", len(events))
	}
	ev := events[0]
	if ev.Kind != ingest.KindEdit || ev.Edit == nil {
		t.Fatalf("Kind=%q Edit=%v; want KindEdit", ev.Kind, ev.Edit)
	}
	if ev.Edit.ExternalID != stored.ExternalID {
		t.Errorf("ExternalID = %q, want %q (must reuse original)", ev.Edit.ExternalID, stored.ExternalID)
	}
	if ev.Edit.NewText != recTextEdited {
		t.Errorf("NewText = %q, want %q", ev.Edit.NewText, recTextEdited)
	}
}

// ---------------------------------------------------------------------
// TestReconciler_IdenticalText_NoEvent — a known external ID whose
// stored text hash MATCHES the fetched text produces zero events.
// ---------------------------------------------------------------------

func TestReconciler_IdenticalText_NoEvent(t *testing.T) {
	t.Parallel()

	stored := recStored(t, recTsInsideMid, recTextOriginal)
	lister := newFakeLister(stored)
	r, sink, _ := buildReconciler(t, lister)

	// Same text on both sides → hashes match → nothing.
	fetched := []slackgo.Message{recMsg(recTsInsideMid, recTextOriginal)}
	stats, err := r.Reconcile(context.Background(), recChannel(), fetched, recWindowStart, recWindowEnd)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if stats != (ReconcileStats{}) {
		t.Errorf("stats = %+v, want zero (identity is quiet)", stats)
	}
	if sink.callCount() != 0 {
		t.Errorf("Sink.Emit called %d times; want 0 for identical text", sink.callCount())
	}
}

// ---------------------------------------------------------------------
// TestReconciler_StoredInWindow_NotFetched_DeleteEvent — a stored row
// inside the window that the fetched slice does NOT contain emits one
// KindDelete event keyed on the stored external ID.
// ---------------------------------------------------------------------

func TestReconciler_StoredInWindow_NotFetched_DeleteEvent(t *testing.T) {
	t.Parallel()

	stored := recStored(t, recTsInsideMid, recTextOriginal)
	lister := newFakeLister(stored)
	r, sink, _ := buildReconciler(t, lister)

	// Fetched set does not contain the stored ts.
	fetched := []slackgo.Message{recMsg(recTsInsideNew, recTextUnknown)}
	stats, err := r.Reconcile(context.Background(), recChannel(), fetched, recWindowStart, recWindowEnd)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if stats.Delete != 1 || stats.New != 1 {
		t.Errorf("stats = %+v, want {New:1, Delete:1}", stats)
	}

	// Locate the delete event in the emitted set (order isn't part of
	// the contract — new is emitted before delete but the AC does not
	// require a specific order).
	var deleteEv *ingest.Event
	for i := range sink.snapshot() {
		if sink.snapshot()[i].Kind == ingest.KindDelete {
			ev := sink.snapshot()[i]
			deleteEv = &ev
			break
		}
	}
	if deleteEv == nil || deleteEv.Delete == nil {
		t.Fatalf("no KindDelete event emitted; events=%+v", sink.snapshot())
	}
	if deleteEv.Delete.ExternalID != stored.ExternalID {
		t.Errorf("Delete.ExternalID = %q, want %q", deleteEv.Delete.ExternalID, stored.ExternalID)
	}
}

// ---------------------------------------------------------------------
// TestReconciler_StoredOutsideWindow_NoSpuriousDelete — a stored row
// whose Timestamp falls outside [windowStart, windowEnd] must NOT be
// treated as a deletion candidate, even if the lister (buggily)
// returns it. This is the anti-"nuke half the channel" guard.
// ---------------------------------------------------------------------

func TestReconciler_StoredOutsideWindow_NoSpuriousDelete(t *testing.T) {
	t.Parallel()

	before := recStored(t, recTsOutsideBefore, recTextOriginal)
	after := recStored(t, recTsOutsideAfter, recTextOriginal)
	// Also seed one in-window row that IS in the fetched set → no event
	// (used to prove the pass still runs).
	inside := recStored(t, recTsInsideMid, recTextOriginal)
	lister := newFakeLister(before, inside, after)

	r, sink, _ := buildReconciler(t, lister)

	fetched := []slackgo.Message{recMsg(recTsInsideMid, recTextOriginal)}
	stats, err := r.Reconcile(context.Background(), recChannel(), fetched, recWindowStart, recWindowEnd)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if stats.Delete != 0 {
		t.Errorf("stats.Delete = %d, want 0 (both stored rows are outside the window)", stats.Delete)
	}
	if sink.callCount() != 0 {
		t.Errorf("Sink.Emit called %d times; want 0", sink.callCount())
	}
}

// ---------------------------------------------------------------------
// TestReconciler_NoHashPersistedOrRead — the ticket requires that
// hashes are computed on the fly at reconciliation time. We prove this
// structurally:
//
//   1. StoredItem's exported field set is exactly {ExternalID, Text,
//      Timestamp} — no Hash / HashHex / ContentHash / TextHash /
//      Digest field. A DB schema cannot round-trip a hash to the
//      reconciler through a struct field that doesn't exist.
//   2. The StoredItemsLister interface exposes exactly one method
//      (List) — the reconciler has no seam to CALL a hash getter with,
//      nor to write a hash setter to.
//   3. A reconcile pass on an edit path emits an Edit without invoking
//      any lister method beyond List (call recorder proves it).
//
// If any of these break, someone has added a hash channel — the test
// fails and the reviewer thinks twice.
// ---------------------------------------------------------------------

func TestReconciler_NoHashPersistedOrRead(t *testing.T) {
	t.Parallel()

	// (1) StoredItem shape audit via reflection.
	rt := reflect.TypeOf(StoredItem{})
	wantFields := map[string]bool{"ExternalID": true, "Text": true, "Timestamp": true}
	if rt.NumField() != len(wantFields) {
		t.Fatalf("StoredItem has %d fields; want exactly %d (%v). "+
			"Add-a-field looks like a hash leak — see reconcile.go docstring.",
			rt.NumField(), len(wantFields), wantFields)
	}
	for i := 0; i < rt.NumField(); i++ {
		name := rt.Field(i).Name
		if !wantFields[name] {
			t.Errorf("StoredItem field %q is unexpected; hash-shaped fields must not appear on the DB seam", name)
		}
		lower := strings.ToLower(name)
		if strings.Contains(lower, "hash") || strings.Contains(lower, "digest") {
			t.Errorf("StoredItem field %q looks hash-shaped; hashes must be computed on the fly", name)
		}
	}

	// (2) Lister seam audit — one and only one method: List.
	li := reflect.TypeOf((*StoredItemsLister)(nil)).Elem()
	if li.NumMethod() != 1 || li.Method(0).Name != "List" {
		t.Errorf("StoredItemsLister methods = %v; want exactly [List] "+
			"(any additional method would be a hash R/W leak)",
			methodNames(li))
	}

	// (3) An edit pass invokes lister.List exactly once and nothing else.
	stored := recStored(t, recTsInsideMid, recTextOriginal)
	lister := newFakeLister(stored)
	r, sink, _ := buildReconciler(t, lister)
	fetched := []slackgo.Message{recMsg(recTsInsideMid, recTextEdited)}
	if _, err := r.Reconcile(context.Background(), recChannel(), fetched, recWindowStart, recWindowEnd); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if len(lister.calls) != 1 {
		t.Errorf("lister.List calls = %d, want 1", len(lister.calls))
	}
	if sink.callCount() != 1 {
		t.Errorf("Emit count = %d, want 1 (edit)", sink.callCount())
	}
}

func methodNames(t reflect.Type) []string {
	out := make([]string, t.NumMethod())
	for i := range out {
		out[i] = t.Method(i).Name
	}
	return out
}

// ---------------------------------------------------------------------
// TestReconciler_MixedPass — a single pass containing all four states
// (new, edit, no-op, delete) produces the exact stat counts and the
// exact events.
// ---------------------------------------------------------------------

func TestReconciler_MixedPass(t *testing.T) {
	t.Parallel()

	// Store view: two in-window rows.
	storedEdited := recStored(t, recTsInsideOld, recTextOriginal) // will edit
	storedNoop := recStored(t, recTsInsideMid, recTextOriginal)   // identical → no event
	storedGone := recStored(t, recTsInsideNew, recTextOriginal)   // will delete (absent from fetched)
	lister := newFakeLister(storedEdited, storedNoop, storedGone)

	// Fetched set:
	//   - recTsInsideOld with EDITED text → edit event
	//   - recTsInsideMid with ORIGINAL text → no event (hash match)
	//   - a fresh ts with UNKNOWN text → new event
	//   - (recTsInsideNew absent from fetched → delete event for storedGone)
	fetched := []slackgo.Message{
		recMsg(recTsInsideOld, recTextEdited),
		recMsg(recTsInsideMid, recTextOriginal),
		recMsg("1700000400.000100", recTextUnknown),
	}

	r, sink, _ := buildReconciler(t, lister)
	stats, err := r.Reconcile(context.Background(), recChannel(), fetched, recWindowStart, recWindowEnd)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if want := (ReconcileStats{New: 1, Edit: 1, Delete: 1}); stats != want {
		t.Errorf("stats = %+v, want %+v", stats, want)
	}
	if sink.callCount() != 3 {
		t.Errorf("emit count = %d, want 3", sink.callCount())
	}
	// Tally by kind.
	var seen struct{ n, e, d int }
	for _, ev := range sink.snapshot() {
		switch ev.Kind {
		case ingest.KindNewItem:
			seen.n++
		case ingest.KindEdit:
			seen.e++
		case ingest.KindDelete:
			seen.d++
		}
	}
	if seen.n != 1 || seen.e != 1 || seen.d != 1 {
		t.Errorf("kinds seen = %+v, want {n:1,e:1,d:1}", seen)
	}
}

// ---------------------------------------------------------------------
// TestReconciler_SkippedSubtypeAndEmpty — a subtyped-skip or a
// content-free fetched message increments Skipped and emits nothing.
// ---------------------------------------------------------------------

func TestReconciler_SkippedSubtypeAndEmpty(t *testing.T) {
	t.Parallel()

	lister := newFakeLister()
	r, sink, _ := buildReconciler(t, lister)

	// Subtyped skip.
	m1 := recMsg(recTsInsideOld, recTextOriginal)
	m1.SubType = "channel_join" // enumerated skip
	// Content-free.
	m2 := recMsg(recTsInsideMid, "")

	stats, err := r.Reconcile(context.Background(), recChannel(), []slackgo.Message{m1, m2}, recWindowStart, recWindowEnd)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if stats.Skipped != 2 {
		t.Errorf("stats.Skipped = %d, want 2", stats.Skipped)
	}
	if stats.New != 0 || stats.Edit != 0 || stats.Delete != 0 {
		t.Errorf("emit-worthy stats = %+v, want all zero", stats)
	}
	if sink.callCount() != 0 {
		t.Errorf("Sink.Emit = %d, want 0", sink.callCount())
	}
}

// ---------------------------------------------------------------------
// TestReconciler_EmptyChannelIDRejected
// ---------------------------------------------------------------------

func TestReconciler_EmptyChannelIDRejected(t *testing.T) {
	t.Parallel()

	lister := newFakeLister()
	r, _, _ := buildReconciler(t, lister)
	ch := Channel{ID: "", Kind: KindPublicChannel}
	if _, err := r.Reconcile(context.Background(), ch, nil, recWindowStart, recWindowEnd); err == nil {
		t.Fatalf("expected error for empty channel ID")
	}
	if len(lister.calls) != 0 {
		t.Errorf("lister called %d times for empty ID; want 0", len(lister.calls))
	}
}

// ---------------------------------------------------------------------
// TestReconciler_DMChannelRefused — a DM Channel passed in produces
// zero events and zero lister calls (defense-in-depth for a mis-wired
// orchestrator).
// ---------------------------------------------------------------------

func TestReconciler_DMChannelRefused(t *testing.T) {
	t.Parallel()

	lister := newFakeLister()
	r, sink, _ := buildReconciler(t, lister)
	ch := Channel{ID: recChanID, Kind: KindDM}
	stats, err := r.Reconcile(context.Background(), ch, []slackgo.Message{recMsg(recTsInsideMid, recTextUnknown)}, recWindowStart, recWindowEnd)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if stats != (ReconcileStats{}) {
		t.Errorf("stats = %+v, want zero (DM refused)", stats)
	}
	if sink.callCount() != 0 {
		t.Errorf("Sink.Emit = %d, want 0 (DM refused)", sink.callCount())
	}
	if len(lister.calls) != 0 {
		t.Errorf("lister.List = %d, want 0 (DM refused before listing)", len(lister.calls))
	}
}

// ---------------------------------------------------------------------
// TestReconciler_ListerError — a lister failure wraps into the
// returned error and no events are emitted.
// ---------------------------------------------------------------------

func TestReconciler_ListerError(t *testing.T) {
	t.Parallel()

	lister := newFakeLister().withErr(errors.New("store on fire"))
	r, sink, _ := buildReconciler(t, lister)
	_, err := r.Reconcile(context.Background(), recChannel(), []slackgo.Message{recMsg(recTsInsideMid, recTextUnknown)}, recWindowStart, recWindowEnd)
	if err == nil {
		t.Fatalf("expected error from lister failure")
	}
	if !strings.Contains(err.Error(), "store on fire") {
		t.Errorf("err = %v, want wrapped %q", err, "store on fire")
	}
	if sink.callCount() != 0 {
		t.Errorf("Sink.Emit = %d, want 0 on lister failure", sink.callCount())
	}
}

// ---------------------------------------------------------------------
// TestReconciler_CtxCancel — a cancelled ctx aborts the pass with a
// wrapped context.Canceled error.
// ---------------------------------------------------------------------

func TestReconciler_CtxCancel(t *testing.T) {
	t.Parallel()

	lister := newFakeLister(recStored(t, recTsInsideMid, recTextOriginal))
	r, _, _ := buildReconciler(t, lister)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := r.Reconcile(ctx, recChannel(), []slackgo.Message{recMsg(recTsInsideMid, recTextEdited)}, recWindowStart, recWindowEnd)
	if err == nil {
		t.Fatalf("expected error from cancelled ctx")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want wrapped context.Canceled", err)
	}
}

// ---------------------------------------------------------------------
// TestReconciler_ListerCallForwardsWindow — the (source, channelID,
// windowStart, windowEnd) tuple the reconciler passes to the lister is
// exactly what Reconcile received.
// ---------------------------------------------------------------------

func TestReconciler_ListerCallForwardsWindow(t *testing.T) {
	t.Parallel()

	lister := newFakeLister()
	r, _, _ := buildReconciler(t, lister)
	if _, err := r.Reconcile(context.Background(), recChannel(), nil, recWindowStart, recWindowEnd); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if len(lister.calls) != 1 {
		t.Fatalf("lister calls = %d, want 1", len(lister.calls))
	}
	got := lister.calls[0]
	if got.source != Source {
		t.Errorf("source = %q, want %q", got.source, Source)
	}
	if got.channelID != recChanID {
		t.Errorf("channelID = %q, want %q", got.channelID, recChanID)
	}
	if !got.windowStart.Equal(recWindowStart) || !got.windowEnd.Equal(recWindowEnd) {
		t.Errorf("(start,end) = (%v,%v), want (%v,%v)", got.windowStart, got.windowEnd, recWindowStart, recWindowEnd)
	}
}
