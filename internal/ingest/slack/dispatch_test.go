package slack

// Tests: dispatch layer — disallow gate, resolver seam, DM/MPDM
// exclusion, ingester wiring (ticket t3.o7w.jy.75.vd).
//
// # Scope
//
// dispatch.go is the last mile between event.Classify and ingest.Sink.
// The tests below drive a real *Dispatcher (built from
// DispatcherConfig with fakes) through:
//
//   - Allowed events → correct Sink.Emit call, correct ingest kind,
//     source="slack", scope=channel ID, metadata carries channel name
//     (from the fake resolver), author user ID, subtype when present,
//     and the constructed permalink.
//   - Disallow-listed channels → no Emit; disallow consulted BEFORE
//     resolver (fake resolver call-count stays zero on a disallowed ID).
//   - Mid-run disallow-file changes → an operator adding a channel to
//     the on-disk file is honoured on the very next event, no restart.
//     Uses a real temp-dir file + DisallowSource.DisallowFunc().
//   - DM / MPDM → never dispatched: both via a raw payload channel_type
//     of "im"/"mpim" (Classify path) AND via a Classified value with a
//     KindDM channel handed directly to DispatchClassified (the
//     reconciler path — the defense-in-depth guard inside
//     DispatchClassified).
//   - Resolver failure semantics (MF1): definitive non-DM Kind →
//     proceed with empty channel name; NON-definitive Kind → DROP with a
//     "would risk DM leak" log line.
//   - Resolver ambiguous / nil info via channelKindFromInfo → error
//     propagates through CachedChannelResolver, nothing cached.
//   - Config validation: nil Sink and nil Resolver reject at construction.
//
// # No-literals discipline
//
// Corpus-adjacent channel / user / text literals come from
// mapping_test.go's fix* constants. Dispatch-specific fixture constants
// (a disallow-list channel ID, a resolver-failure channel ID, DM/MPDM
// channel IDs, subtype string constants, log-line substrings) are
// declared at the top of THIS file. Nothing collides with the corpus
// deny-set enforced by testkit/lint_test.go.

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/slack-go/slack"
	"github.com/slack-go/slack/socketmode"

	"github.com/gabemahoney/recall/internal/ingest"
)

// ---------------------------------------------------------------------
// Dispatch-only fixture constants.
// ---------------------------------------------------------------------

const (
	// A channel ID that will appear on the disallow list in every test
	// that exercises the disallow gate. Distinct from the fix* IDs so
	// the "allowed" and "disallowed" cases never accidentally alias.
	dispChanDisallowed = "C0DISPBLOCK"

	// A channel ID that will fail resolution in the resolver-error
	// tests. Distinct again — a shared ID between the "resolver ok" and
	// "resolver fails" cases would let a stray cache entry in the fake
	// resolver mask a bug.
	dispChanResolverErr = "C0DISPRESERR"

	// DM/MPDM container IDs used by the DispatchClassified DM guard case
	// (the Classify path is exercised via raw ChannelType strings
	// declared in event_test.go).
	dispChanDMID   = "D0DISPDM001"
	dispChanMPDMID = "G0DISPMPDM01"

	// Fake resolver's rendered channel name for fixChannelIDA. Distinct
	// from mapping_test.go's fixChannelNameA so a wire-crossing between
	// the resolver output and the event.Channel.Name path is obvious.
	dispChanName = "dispatch-alpha"

	// Disallow-list on-disk file name inside t.TempDir(). Mirrors the
	// disallow_test.go convention.
	dispDisallowFile = "disallow.txt"

	// A subtype string that is NOT on the skip list and DOES belong in
	// metadata.subtype when present. me_message is the canonical example
	// (also used by mapping_test.go).
	dispSubtypeMe = "me_message"

	// Substrings the dispatch log emits on the MF1 paths. Asserted as
	// substrings rather than full lines so a future formatter tweak
	// (adding a trailing hint, changing punctuation) does not force a
	// test edit.
	dispLogDMLeakSubstr    = "would risk DM leak"
	dispLogProceedSubstr   = "proceeding with empty channel name"
	dispLogResolverDMSubstr = "resolver reported DM/MPDM"
)

// ---------------------------------------------------------------------
// Fake ingest.Sink — records every Emit for later inspection.
// ---------------------------------------------------------------------

// recordingSink implements ingest.Sink by appending each event to an
// in-memory slice. A configurable emitErr lets a case exercise the
// "sink emit fails → DispatchClassified returns wrapped error" path.
type recordingSink struct {
	mu       sync.Mutex
	events   []ingest.Event
	emitErr  error
	calls    int
}

func (s *recordingSink) Emit(ctx context.Context, ev ingest.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.emitErr != nil {
		return s.emitErr
	}
	s.events = append(s.events, ev)
	return nil
}

func (s *recordingSink) snapshot() []ingest.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]ingest.Event, len(s.events))
	copy(out, s.events)
	return out
}

func (s *recordingSink) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// ---------------------------------------------------------------------
// Fake ChannelResolver — a table-backed resolver that returns a
// prepared Channel per ID, or a prepared error, and counts calls.
// ---------------------------------------------------------------------

type fakeResolver struct {
	mu       sync.Mutex
	channels map[string]Channel
	errs     map[string]error
	calls    map[string]int
}

func newFakeResolver() *fakeResolver {
	return &fakeResolver{
		channels: map[string]Channel{},
		errs:     map[string]error{},
		calls:    map[string]int{},
	}
}

// with is a fluent helper: registers a successful resolution for id.
func (f *fakeResolver) with(id, name string, kind ChannelKind) *fakeResolver {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.channels[id] = Channel{ID: id, Name: name, Kind: kind}
	return f
}

// withErr registers a resolution failure for id.
func (f *fakeResolver) withErr(id string, err error) *fakeResolver {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.errs[id] = err
	return f
}

func (f *fakeResolver) Resolve(ctx context.Context, id string) (Channel, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[id]++
	if err, ok := f.errs[id]; ok {
		return Channel{}, err
	}
	if ch, ok := f.channels[id]; ok {
		return ch, nil
	}
	// A resolver miss is a genuine ops event — the test either registered
	// the channel or it did not; a silent zero-Channel would mask bugs.
	return Channel{}, errors.New("fakeResolver: no entry for " + id)
}

func (f *fakeResolver) callsFor(id string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[id]
}

// ---------------------------------------------------------------------
// Fake slackChannelInfo — feeds CachedChannelResolver in the direct-
// channelKindFromInfo tests. Returns a preconfigured *slack.Channel or
// an error per ID.
// ---------------------------------------------------------------------

type fakeChannelInfo struct {
	mu    sync.Mutex
	byID  map[string]*slack.Channel
	errs  map[string]error
	calls int
}

func newFakeChannelInfo() *fakeChannelInfo {
	return &fakeChannelInfo{byID: map[string]*slack.Channel{}, errs: map[string]error{}}
}

func (f *fakeChannelInfo) GetConversationInfoContext(ctx context.Context, in *slack.GetConversationInfoInput) (*slack.Channel, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if err, ok := f.errs[in.ChannelID]; ok {
		return nil, err
	}
	if c, ok := f.byID[in.ChannelID]; ok {
		return c, nil
	}
	return nil, errors.New("fakeChannelInfo: no entry for " + in.ChannelID)
}

// ---------------------------------------------------------------------
// Dispatcher construction helpers.
// ---------------------------------------------------------------------

// buildDispatcher wires a Dispatcher with defaults sane for most tests:
// a recordingSink, the given resolver, an admit-everything disallow (or
// nil), and NewPermalinker over fixWorkspaceBaseURL so metadata.permalink
// assertions can predict the exact URL.
func buildDispatcher(t *testing.T, resolver ChannelResolver, disallow DisallowFunc, log *bytes.Buffer) (*Dispatcher, *recordingSink) {
	t.Helper()
	sink := &recordingSink{}
	cfg := DispatcherConfig{
		Sink:      sink,
		Disallow:  disallow,
		Resolver:  resolver,
		Permalink: NewPermalinker(fixWorkspaceBaseURL),
		LogSink:   log,
	}
	d, err := NewDispatcher(cfg)
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}
	return d, sink
}

// ---------------------------------------------------------------------
// TestDispatcher_NewValidation covers the NewDispatcher input-validation
// contract: nil Sink and nil Resolver are hard errors; nil Disallow /
// Permalink / LogSink are all legal.
// ---------------------------------------------------------------------

func TestDispatcher_NewValidation(t *testing.T) {
	t.Parallel()

	t.Run("nil Sink → error", func(t *testing.T) {
		t.Parallel()
		_, err := NewDispatcher(DispatcherConfig{Resolver: newFakeResolver()})
		if err == nil {
			t.Fatalf("expected error for nil Sink")
		}
	})
	t.Run("nil Resolver → error", func(t *testing.T) {
		t.Parallel()
		_, err := NewDispatcher(DispatcherConfig{Sink: &recordingSink{}})
		if err == nil {
			t.Fatalf("expected error for nil Resolver")
		}
	})
	t.Run("nil Disallow / Permalink / LogSink → OK", func(t *testing.T) {
		t.Parallel()
		d, err := NewDispatcher(DispatcherConfig{
			Sink:     &recordingSink{},
			Resolver: newFakeResolver(),
		})
		if err != nil || d == nil {
			t.Fatalf("unexpected: d=%v err=%v", d, err)
		}
	})
}

// ---------------------------------------------------------------------
// TestDispatchEvent_NewMessage — the happy path across a raw
// socketmode envelope: plain message on a public channel resolves,
// classifies, dispatches. Asserts every AC clause about the emitted
// event shape.
// ---------------------------------------------------------------------

func TestDispatchEvent_NewMessage(t *testing.T) {
	t.Parallel()

	resolver := newFakeResolver().with(fixChannelIDA, dispChanName, KindPublicChannel)
	log := &bytes.Buffer{}
	d, sink := buildDispatcher(t, resolver, nil, log)

	if err := d.DispatchEvent(context.Background(), wrapEvent(plainInnerMessage())); err != nil {
		t.Fatalf("DispatchEvent: %v", err)
	}

	events := sink.snapshot()
	if len(events) != 1 {
		t.Fatalf("Emit called %d times, want 1 (log=%q)", len(events), log.String())
	}
	ev := events[0]
	if ev.Kind != ingest.KindNewItem || ev.NewItem == nil {
		t.Fatalf("Kind=%q NewItem=%v; want KindNewItem with non-nil NewItem", ev.Kind, ev.NewItem)
	}
	item := ev.NewItem
	if item.Source != Source {
		t.Errorf("Source = %q, want %q", item.Source, Source)
	}
	if item.Scope != fixChannelIDA {
		t.Errorf("Scope = %q, want %q", item.Scope, fixChannelIDA)
	}
	if item.ExternalID != ExternalID(fixChannelIDA, fixTsOther) {
		t.Errorf("ExternalID = %q, want %q", item.ExternalID,
			ExternalID(fixChannelIDA, fixTsOther))
	}
	if item.Author != fixUserID {
		t.Errorf("Author = %q, want %q", item.Author, fixUserID)
	}
	wantPermalink := BuildPermalink(fixWorkspaceBaseURL, fixChannelIDA, fixTsOther)
	if item.SourceRef != wantPermalink {
		t.Errorf("SourceRef = %q, want %q", item.SourceRef, wantPermalink)
	}
	meta := mustParseMeta(t, item.MetadataJSON)
	if got := meta["channel"]; got != dispChanName {
		t.Errorf("metadata.channel = %v, want %q (resolver-provided)", got, dispChanName)
	}
	if got := meta["author_user_id"]; got != fixUserID {
		t.Errorf("metadata.author_user_id = %v, want %q", got, fixUserID)
	}
	if got := meta["permalink"]; got != wantPermalink {
		t.Errorf("metadata.permalink = %v, want %q", got, wantPermalink)
	}
	// Plain message → no subtype key.
	if _, present := meta["subtype"]; present {
		t.Errorf("metadata.subtype present on a no-subtype message; blob=%s", item.MetadataJSON)
	}
	if resolver.callsFor(fixChannelIDA) != 1 {
		t.Errorf("resolver.Resolve calls for %q = %d, want 1",
			fixChannelIDA, resolver.callsFor(fixChannelIDA))
	}
}

// TestDispatchEvent_SubtypedNewMessage covers the "subtype when present"
// clause: a me_message ingest carries the subtype key verbatim.
func TestDispatchEvent_SubtypedNewMessage(t *testing.T) {
	t.Parallel()

	resolver := newFakeResolver().with(fixChannelIDA, dispChanName, KindPublicChannel)
	d, sink := buildDispatcher(t, resolver, nil, nil)

	m := plainInnerMessage()
	m.SubType = dispSubtypeMe
	if err := d.DispatchEvent(context.Background(), wrapEvent(m)); err != nil {
		t.Fatalf("DispatchEvent: %v", err)
	}
	events := sink.snapshot()
	if len(events) != 1 {
		t.Fatalf("Emit calls = %d, want 1", len(events))
	}
	meta := mustParseMeta(t, events[0].NewItem.MetadataJSON)
	if got := meta["subtype"]; got != dispSubtypeMe {
		t.Errorf("metadata.subtype = %v, want %q", got, dispSubtypeMe)
	}
}

// TestDispatchEvent_Edit — message_changed reaches Sink.Emit as an
// Edit event with the composite external ID pinned to the ORIGINAL ts.
func TestDispatchEvent_Edit(t *testing.T) {
	t.Parallel()

	resolver := newFakeResolver().with(fixChannelIDA, dispChanName, KindPublicChannel)
	d, sink := buildDispatcher(t, resolver, nil, nil)

	if err := d.DispatchEvent(context.Background(), wrapEvent(editedInnerMessage())); err != nil {
		t.Fatalf("DispatchEvent: %v", err)
	}
	events := sink.snapshot()
	if len(events) != 1 {
		t.Fatalf("Emit calls = %d, want 1", len(events))
	}
	ev := events[0]
	if ev.Kind != ingest.KindEdit || ev.Edit == nil {
		t.Fatalf("Kind=%q Edit=%v; want KindEdit", ev.Kind, ev.Edit)
	}
	if ev.Edit.Source != Source {
		t.Errorf("Source = %q, want %q", ev.Edit.Source, Source)
	}
	want := ExternalID(fixChannelIDA, fixEditOriginalTs)
	if ev.Edit.ExternalID != want {
		t.Errorf("ExternalID = %q, want %q", ev.Edit.ExternalID, want)
	}
	if ev.Edit.NewText != fixEditText {
		t.Errorf("NewText = %q, want %q", ev.Edit.NewText, fixEditText)
	}
}

// TestDispatchEvent_Delete — message_deleted reaches Sink.Emit as a
// Delete event keyed on (channel, deleted_ts).
func TestDispatchEvent_Delete(t *testing.T) {
	t.Parallel()

	resolver := newFakeResolver().with(fixChannelIDA, dispChanName, KindPublicChannel)
	d, sink := buildDispatcher(t, resolver, nil, nil)

	if err := d.DispatchEvent(context.Background(), wrapEvent(deletedInnerMessage())); err != nil {
		t.Fatalf("DispatchEvent: %v", err)
	}
	events := sink.snapshot()
	if len(events) != 1 {
		t.Fatalf("Emit calls = %d, want 1", len(events))
	}
	ev := events[0]
	if ev.Kind != ingest.KindDelete || ev.Delete == nil {
		t.Fatalf("Kind=%q Delete=%v; want KindDelete", ev.Kind, ev.Delete)
	}
	want := ExternalID(fixChannelIDA, fixDeletedTs)
	if ev.Delete.ExternalID != want {
		t.Errorf("ExternalID = %q, want %q", ev.Delete.ExternalID, want)
	}
}

// ---------------------------------------------------------------------
// TestDispatchEvent_DisallowGate — a disallow-listed channel produces
// no Sink.Emit call AND does not pay the resolver round trip. The gate
// runs BEFORE resolution per the file's contract.
// ---------------------------------------------------------------------

func TestDispatchEvent_DisallowGate(t *testing.T) {
	t.Parallel()

	// Resolver would return a valid channel; the gate must stop first.
	resolver := newFakeResolver().
		with(fixChannelIDA, dispChanName, KindPublicChannel).
		with(dispChanDisallowed, dispChanName, KindPublicChannel)
	disallow := DisallowFunc(func(id string) bool { return id == dispChanDisallowed })

	d, sink := buildDispatcher(t, resolver, disallow, nil)

	// Same message shape but on the disallowed channel.
	m := plainInnerMessage()
	m.Channel = dispChanDisallowed
	if err := d.DispatchEvent(context.Background(), wrapEvent(m)); err != nil {
		t.Fatalf("DispatchEvent: %v", err)
	}
	if sink.callCount() != 0 {
		t.Fatalf("Sink.Emit called %d times, want 0", sink.callCount())
	}
	if resolver.callsFor(dispChanDisallowed) != 0 {
		t.Errorf("resolver called for disallowed channel; want 0 calls, got %d",
			resolver.callsFor(dispChanDisallowed))
	}

	// Sanity: an ADMITTED channel on the same dispatcher still emits.
	if err := d.DispatchEvent(context.Background(), wrapEvent(plainInnerMessage())); err != nil {
		t.Fatalf("DispatchEvent (admitted): %v", err)
	}
	if sink.callCount() != 1 {
		t.Fatalf("Sink.Emit for admitted channel = %d, want 1", sink.callCount())
	}
}

// TestDispatchEvent_DisallowFileHotReload — the ticket's "list changes
// honoured without restart" AC. Uses a real temp-dir file and
// DisallowSource.DisallowFunc(). First event admits; then the file is
// rewritten to include the channel; second event drops without the
// dispatcher being touched.
func TestDispatchEvent_DisallowFileHotReload(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	path := filepath.Join(dir, dispDisallowFile)
	// Start with an empty file → admit everything.
	if err := os.WriteFile(path, []byte(""), 0o600); err != nil {
		t.Fatalf("write initial disallow file: %v", err)
	}
	src := DisallowSource{Path: path}

	resolver := newFakeResolver().with(fixChannelIDA, dispChanName, KindPublicChannel)
	d, sink := buildDispatcher(t, resolver, src.DisallowFunc(), nil)

	// Event 1: file admits → emit.
	if err := d.DispatchEvent(context.Background(), wrapEvent(plainInnerMessage())); err != nil {
		t.Fatalf("DispatchEvent 1: %v", err)
	}
	if sink.callCount() != 1 {
		t.Fatalf("after event 1: Emit calls = %d, want 1", sink.callCount())
	}

	// Operator edits the file mid-run — adds fixChannelIDA.
	if err := os.WriteFile(path, []byte(fixChannelIDA+"\n"), 0o600); err != nil {
		t.Fatalf("rewrite disallow file: %v", err)
	}

	// Event 2: same channel, dispatcher unchanged. Must be dropped.
	if err := d.DispatchEvent(context.Background(), wrapEvent(plainInnerMessage())); err != nil {
		t.Fatalf("DispatchEvent 2: %v", err)
	}
	if sink.callCount() != 1 {
		t.Fatalf("after event 2: Emit calls = %d, want still 1 (edit ignored)", sink.callCount())
	}

	// Third event with the file cleared again — must re-admit.
	if err := os.WriteFile(path, []byte(""), 0o600); err != nil {
		t.Fatalf("clear disallow file: %v", err)
	}
	if err := d.DispatchEvent(context.Background(), wrapEvent(plainInnerMessage())); err != nil {
		t.Fatalf("DispatchEvent 3: %v", err)
	}
	if sink.callCount() != 2 {
		t.Fatalf("after event 3: Emit calls = %d, want 2 (file cleared)", sink.callCount())
	}
}

// ---------------------------------------------------------------------
// TestDispatchEvent_DMNeverDispatched — DM/MPDM raw envelopes never
// reach the sink. Two entry points: the Classify path (raw
// channel_type = "im" / "mpim") and the DispatchClassified path (a
// reconciler-shaped Classified with Channel.Kind = KindDM/KindGroupDM).
// ---------------------------------------------------------------------

func TestDispatchEvent_DMNeverDispatched(t *testing.T) {
	t.Parallel()

	resolver := newFakeResolver().
		with(fixChannelIDA, dispChanName, KindPublicChannel).
		with(dispChanDMID, dispChanName, KindDM).
		with(dispChanMPDMID, dispChanName, KindGroupDM)

	t.Run("Classify path: channel_type=im → drop", func(t *testing.T) {
		t.Parallel()
		d, sink := buildDispatcher(t, resolver, nil, nil)
		m := plainInnerMessage()
		m.ChannelType = slackChanTypeIM
		if err := d.DispatchEvent(context.Background(), wrapEvent(m)); err != nil {
			t.Fatalf("DispatchEvent: %v", err)
		}
		if sink.callCount() != 0 {
			t.Fatalf("Sink.Emit called for DM; want 0, got %d", sink.callCount())
		}
	})

	t.Run("Classify path: channel_type=mpim → drop", func(t *testing.T) {
		t.Parallel()
		d, sink := buildDispatcher(t, resolver, nil, nil)
		m := plainInnerMessage()
		m.ChannelType = slackChanTypeMPIM
		if err := d.DispatchEvent(context.Background(), wrapEvent(m)); err != nil {
			t.Fatalf("DispatchEvent: %v", err)
		}
		if sink.callCount() != 0 {
			t.Fatalf("Sink.Emit called for MPIM; want 0, got %d", sink.callCount())
		}
	})

	t.Run("DispatchClassified path: reconciler-built Classified with KindDM → drop", func(t *testing.T) {
		t.Parallel()
		d, sink := buildDispatcher(t, resolver, nil, nil)
		c := Classified{
			Class:        ClassNew,
			Channel:      Channel{ID: dispChanDMID, Kind: KindDM},
			Message:      Message{Type: "message", User: fixUserID, Text: fixText, Ts: fixTsOther},
			KindDefinite: true,
		}
		if err := d.DispatchClassified(context.Background(), c); err != nil {
			t.Fatalf("DispatchClassified: %v", err)
		}
		if sink.callCount() != 0 {
			t.Fatalf("Sink.Emit called for reconciler-DM; want 0, got %d", sink.callCount())
		}
	})

	t.Run("DispatchClassified path: reconciler-built Classified with KindGroupDM → drop", func(t *testing.T) {
		t.Parallel()
		d, sink := buildDispatcher(t, resolver, nil, nil)
		c := Classified{
			Class:        ClassNew,
			Channel:      Channel{ID: dispChanMPDMID, Kind: KindGroupDM},
			Message:      Message{Type: "message", User: fixUserID, Text: fixText, Ts: fixTsOther},
			KindDefinite: true,
		}
		if err := d.DispatchClassified(context.Background(), c); err != nil {
			t.Fatalf("DispatchClassified: %v", err)
		}
		if sink.callCount() != 0 {
			t.Fatalf("Sink.Emit called for reconciler-MPDM; want 0, got %d", sink.callCount())
		}
	})

	t.Run("resolver reports DM after admit → drop with log", func(t *testing.T) {
		t.Parallel()
		// Payload says public channel; resolver flips it to DM. Guard
		// must catch this on the post-resolution branch.
		res := newFakeResolver().with(fixChannelIDA, dispChanName, KindDM)
		log := &bytes.Buffer{}
		d, sink := buildDispatcher(t, res, nil, log)
		if err := d.DispatchEvent(context.Background(), wrapEvent(plainInnerMessage())); err != nil {
			t.Fatalf("DispatchEvent: %v", err)
		}
		if sink.callCount() != 0 {
			t.Fatalf("Sink.Emit called after resolver reported DM; want 0, got %d",
				sink.callCount())
		}
		if !strings.Contains(log.String(), dispLogResolverDMSubstr) {
			t.Errorf("log missing %q; got %q", dispLogResolverDMSubstr, log.String())
		}
	})
}

// ---------------------------------------------------------------------
// TestDispatchEvent_IgnoreClass — Classify's ClassIgnore outputs
// (non-EventsAPI, skipped subtype, content-free) never reach the sink.
// ---------------------------------------------------------------------

func TestDispatchEvent_IgnoreClass(t *testing.T) {
	t.Parallel()

	resolver := newFakeResolver().with(fixChannelIDA, dispChanName, KindPublicChannel)
	d, sink := buildDispatcher(t, resolver, nil, nil)

	// Skipped subtype.
	if err := d.DispatchEvent(context.Background(),
		wrapEvent(skippedInnerMessage(fixIgnoredSubtypeA))); err != nil {
		t.Fatalf("DispatchEvent: %v", err)
	}
	// Empty text and no blocks.
	m := plainInnerMessage()
	m.Text = ""
	if err := d.DispatchEvent(context.Background(), wrapEvent(m)); err != nil {
		t.Fatalf("DispatchEvent: %v", err)
	}
	if sink.callCount() != 0 {
		t.Fatalf("Sink.Emit called for ignored class; want 0, got %d", sink.callCount())
	}
}

// ---------------------------------------------------------------------
// TestDispatchClassified_EmptyChannelIDDropped — defense-in-depth #2:
// a Classified whose Channel.ID is empty never emits, regardless of
// Class. Guards against a reconciler bug that forgets to set the ID.
// ---------------------------------------------------------------------

func TestDispatchClassified_EmptyChannelIDDropped(t *testing.T) {
	t.Parallel()

	d, sink := buildDispatcher(t, newFakeResolver(), nil, nil)
	c := Classified{
		Class:        ClassNew,
		Channel:      Channel{ID: "", Kind: KindPublicChannel},
		Message:      Message{Type: "message", User: fixUserID, Text: fixText, Ts: fixTsOther},
		KindDefinite: true,
	}
	if err := d.DispatchClassified(context.Background(), c); err != nil {
		t.Fatalf("DispatchClassified: %v", err)
	}
	if sink.callCount() != 0 {
		t.Fatalf("Sink.Emit called for empty channel ID; want 0", )
	}
}

// ---------------------------------------------------------------------
// Resolver-failure semantics (MF1).
// ---------------------------------------------------------------------

// TestDispatchEvent_ResolverErrorDefiniteKindProceeds — a resolver
// failure on a payload whose channel_type WAS present (KindDefinite =
// true, non-DM) admits the event with an empty channel name and logs
// the resolver miss. This is the "don't lose the message just because
// Web API blipped" contract.
func TestDispatchEvent_ResolverErrorDefiniteKindProceeds(t *testing.T) {
	t.Parallel()

	resolver := newFakeResolver().withErr(fixChannelIDA, errors.New("web api down"))
	log := &bytes.Buffer{}
	d, sink := buildDispatcher(t, resolver, nil, log)

	// plainInnerMessage sets ChannelType = "channel" → KindDefinite=true.
	if err := d.DispatchEvent(context.Background(), wrapEvent(plainInnerMessage())); err != nil {
		t.Fatalf("DispatchEvent: %v", err)
	}
	events := sink.snapshot()
	if len(events) != 1 {
		t.Fatalf("Emit calls = %d, want 1 (definite Kind must proceed)", len(events))
	}
	item := events[0].NewItem
	if item == nil {
		t.Fatalf("NewItem = nil, want non-nil")
	}
	// Channel name is empty (resolver failed, no name learned).
	meta := mustParseMeta(t, item.MetadataJSON)
	if got := meta["channel"]; got != "" {
		t.Errorf("metadata.channel = %v, want empty (resolver failed)", got)
	}
	// Author + permalink still populated — the other required keys.
	if got := meta["author_user_id"]; got != fixUserID {
		t.Errorf("metadata.author_user_id = %v, want %q", got, fixUserID)
	}
	if got := meta["permalink"]; got != BuildPermalink(fixWorkspaceBaseURL, fixChannelIDA, fixTsOther) {
		t.Errorf("metadata.permalink = %v, want constructed URL", got)
	}
	if !strings.Contains(log.String(), dispLogProceedSubstr) {
		t.Errorf("log missing %q; got %q", dispLogProceedSubstr, log.String())
	}
}

// TestDispatchEvent_ResolverErrorNonDefiniteDropped — a resolver failure
// on a payload with NO channel_type (KindDefinite = false) drops the
// event with a "would risk DM leak" log line. This is MF1.
func TestDispatchEvent_ResolverErrorNonDefiniteDropped(t *testing.T) {
	t.Parallel()

	resolver := newFakeResolver().withErr(fixChannelIDA, errors.New("web api down"))
	log := &bytes.Buffer{}
	d, sink := buildDispatcher(t, resolver, nil, log)

	m := plainInnerMessage()
	m.ChannelType = "" // absent → classifier falls back → KindDefinite=false
	if err := d.DispatchEvent(context.Background(), wrapEvent(m)); err != nil {
		t.Fatalf("DispatchEvent: %v", err)
	}
	if sink.callCount() != 0 {
		t.Fatalf("Sink.Emit called on non-definite Kind + resolver error; want 0, got %d",
			sink.callCount())
	}
	if !strings.Contains(log.String(), dispLogDMLeakSubstr) {
		t.Errorf("log missing %q substring; got %q", dispLogDMLeakSubstr, log.String())
	}
}

// ---------------------------------------------------------------------
// TestDispatchEvent_SinkEmitErrorPropagates — Sink.Emit returning an
// error causes DispatchEvent to return a wrapped error so the tail's
// Run loop can log it.
// ---------------------------------------------------------------------

func TestDispatchEvent_SinkEmitErrorPropagates(t *testing.T) {
	t.Parallel()

	resolver := newFakeResolver().with(fixChannelIDA, dispChanName, KindPublicChannel)
	sink := &recordingSink{emitErr: errors.New("sink boom")}
	d, err := NewDispatcher(DispatcherConfig{
		Sink:      sink,
		Resolver:  resolver,
		Permalink: NewPermalinker(fixWorkspaceBaseURL),
	})
	if err != nil {
		t.Fatalf("NewDispatcher: %v", err)
	}

	err = d.DispatchEvent(context.Background(), wrapEvent(plainInnerMessage()))
	if err == nil {
		t.Fatalf("expected error from Sink.Emit failure")
	}
	if !strings.Contains(err.Error(), "sink boom") {
		t.Errorf("error = %v, want wrapped %q", err, "sink boom")
	}
}

// ---------------------------------------------------------------------
// TestDispatcher_Run — Run() consumes from a channel until it closes,
// dispatching each event. Race-clean.
// ---------------------------------------------------------------------

func TestDispatcher_Run(t *testing.T) {
	t.Parallel()

	resolver := newFakeResolver().with(fixChannelIDA, dispChanName, KindPublicChannel)
	d, sink := buildDispatcher(t, resolver, nil, nil)

	events := make(chan struct{}, 0) // sync unused; use a real socketmode chan
	// Real channel type Run consumes.
	realCh := make(chan interface{}) // placeholder — see below
	_ = events
	_ = realCh

	// Use the real socketmode.Event channel Run expects.
	ch := makeSocketChan()
	done := make(chan struct{})
	go func() {
		d.Run(context.Background(), ch)
		close(done)
	}()
	ch <- wrapEvent(plainInnerMessage())
	ch <- wrapEvent(editedInnerMessage())
	ch <- wrapEvent(deletedInnerMessage())
	close(ch)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("Run did not exit within 2s after channel close")
	}

	if sink.callCount() != 3 {
		t.Fatalf("Sink.Emit called %d times, want 3", sink.callCount())
	}
	// Sanity that the three kinds are what we expect, in order.
	events2 := sink.snapshot()
	wantKinds := []ingest.Kind{ingest.KindNewItem, ingest.KindEdit, ingest.KindDelete}
	for i, k := range wantKinds {
		if events2[i].Kind != k {
			t.Errorf("event %d Kind = %q, want %q", i, events2[i].Kind, k)
		}
	}
}

// TestDispatcher_RunContextCancel — Run exits when ctx cancels even if
// the events channel stays open.
func TestDispatcher_RunContextCancel(t *testing.T) {
	t.Parallel()

	resolver := newFakeResolver().with(fixChannelIDA, dispChanName, KindPublicChannel)
	d, _ := buildDispatcher(t, resolver, nil, nil)

	ctx, cancel := context.WithCancel(context.Background())
	ch := makeSocketChan()
	done := make(chan struct{})
	go func() {
		d.Run(ctx, ch)
		close(done)
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("Run did not exit within 2s after ctx cancel")
	}
	// Cleanup: draining channel not required.
	_ = ch
}

// ---------------------------------------------------------------------
// CachedChannelResolver direct tests — channelKindFromInfo's ambiguity
// (MF2) surfaces as an error and nothing is cached.
// ---------------------------------------------------------------------

func TestCachedChannelResolver_ChannelKinds(t *testing.T) {
	t.Parallel()

	// A channel with IsChannel=true → KindPublicChannel.
	// A private group (IsGroup / IsPrivate) → KindPrivateChannel.
	// A DM (IsIM) → KindDM.
	// An MPDM (IsMpIM) → KindGroupDM.
	// An ambiguous response (no flags) → error.
	pub := &slack.Channel{
		GroupConversation: slack.GroupConversation{
			Conversation: slack.Conversation{ID: fixChannelIDA},
			Name:         dispChanName,
		},
		IsChannel: true,
	}
	priv := &slack.Channel{
		GroupConversation: slack.GroupConversation{
			Conversation: slack.Conversation{ID: fixChannelIDB, IsPrivate: true},
			Name:         dispChanName,
		},
	}
	dm := &slack.Channel{
		GroupConversation: slack.GroupConversation{
			Conversation: slack.Conversation{ID: dispChanDMID, IsIM: true},
		},
	}
	mpim := &slack.Channel{
		GroupConversation: slack.GroupConversation{
			Conversation: slack.Conversation{ID: dispChanMPDMID, IsMpIM: true},
		},
	}
	ambiguous := &slack.Channel{
		GroupConversation: slack.GroupConversation{
			Conversation: slack.Conversation{ID: dispChanResolverErr},
		},
	}

	api := newFakeChannelInfo()
	api.byID[fixChannelIDA] = pub
	api.byID[fixChannelIDB] = priv
	api.byID[dispChanDMID] = dm
	api.byID[dispChanMPDMID] = mpim
	api.byID[dispChanResolverErr] = ambiguous

	r := NewCachedChannelResolver(api)

	t.Run("public channel", func(t *testing.T) {
		got, err := r.Resolve(context.Background(), fixChannelIDA)
		if err != nil {
			t.Fatalf("Resolve public: %v", err)
		}
		if got.Kind != KindPublicChannel {
			t.Errorf("Kind = %q, want %q", got.Kind, KindPublicChannel)
		}
		if got.Name != dispChanName {
			t.Errorf("Name = %q, want %q", got.Name, dispChanName)
		}
	})
	t.Run("private group", func(t *testing.T) {
		got, err := r.Resolve(context.Background(), fixChannelIDB)
		if err != nil {
			t.Fatalf("Resolve private: %v", err)
		}
		if got.Kind != KindPrivateChannel {
			t.Errorf("Kind = %q, want %q", got.Kind, KindPrivateChannel)
		}
	})
	t.Run("DM", func(t *testing.T) {
		got, err := r.Resolve(context.Background(), dispChanDMID)
		if err != nil {
			t.Fatalf("Resolve DM: %v", err)
		}
		if got.Kind != KindDM {
			t.Errorf("Kind = %q, want %q", got.Kind, KindDM)
		}
	})
	t.Run("MPDM", func(t *testing.T) {
		got, err := r.Resolve(context.Background(), dispChanMPDMID)
		if err != nil {
			t.Fatalf("Resolve MPDM: %v", err)
		}
		if got.Kind != KindGroupDM {
			t.Errorf("Kind = %q, want %q", got.Kind, KindGroupDM)
		}
	})
	t.Run("ambiguous info → error, not cached", func(t *testing.T) {
		_, err := r.Resolve(context.Background(), dispChanResolverErr)
		if err == nil {
			t.Fatalf("expected error for ambiguous info")
		}
		// Second call must still ERROR (not admitted as a stale cache
		// entry). If the first call had accidentally cached anything,
		// the second call would either return that cached value or a
		// nil error — both are failure modes we care about.
		if _, err2 := r.Resolve(context.Background(), dispChanResolverErr); err2 == nil {
			t.Errorf("second Resolve returned nil error; ambiguous responses must not cache")
		}
	})
}

func TestCachedChannelResolver_EmptyIDErrors(t *testing.T) {
	t.Parallel()

	r := NewCachedChannelResolver(newFakeChannelInfo())
	if _, err := r.Resolve(context.Background(), ""); err == nil {
		t.Errorf("expected error for empty channel ID")
	}
}

func TestCachedChannelResolver_CachesSuccessfulLookup(t *testing.T) {
	t.Parallel()

	api := newFakeChannelInfo()
	api.byID[fixChannelIDA] = &slack.Channel{
		GroupConversation: slack.GroupConversation{
			Conversation: slack.Conversation{ID: fixChannelIDA},
			Name:         dispChanName,
		},
		IsChannel: true,
	}
	r := NewCachedChannelResolver(api)
	for i := 0; i < 5; i++ {
		if _, err := r.Resolve(context.Background(), fixChannelIDA); err != nil {
			t.Fatalf("Resolve %d: %v", i, err)
		}
	}
	if api.calls != 1 {
		t.Errorf("underlying API called %d times over 5 Resolve calls; want 1 (cache miss)", api.calls)
	}
}

// makeSocketChan returns a buffered channel of the concrete type
// Dispatcher.Run consumes. Extracted so TestDispatcher_Run and
// TestDispatcher_RunContextCancel share the same construction.
func makeSocketChan() chan socketmode.Event { return make(chan socketmode.Event, 8) }
