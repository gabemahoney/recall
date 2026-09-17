package slack

// Tests: socketmode `message` event classifier + permalink builder
// (ticket t3.o7w.jy.75.g5).
//
// # Scope
//
// event.go's Classify is a pure function of (socketmode.Event,
// Permalinker) → Classified. It has three responsibilities:
//
//   - Recognise which subtype family a raw envelope belongs to (new /
//     edit / delete / ignore) and unwrap the payload accordingly.
//   - Populate a Channel context (ID + kind) so the dispatch layer's
//     defense-in-depth DM check and disallow-list read can run
//     without re-parsing the transport shape.
//   - Attach a permalink to a fresh message via the injected
//     Permalinker (D1: URL is BUILT, never fetched), and degrade
//     gracefully to "" when the Permalinker is nil.
//
// The tests below cover every branch by feeding fabricated
// *slackevents.MessageEvent payloads through Classify (wrapped in the
// minimal socketmode.Event envelope Classify inspects) and asserting:
//
//   - the Class tag,
//   - the Channel.ID / Channel.Kind Classify populates,
//   - the Message fields Classify hands off to mapping.MapNewMessage /
//     MapEditedMessage,
//   - end-to-end that Classify + the appropriate Map* function together
//     produce the expected ingest.NewItem / Edit / Delete — including
//     the constructed permalink appearing in MetadataJSON.permalink and
//     NewItem.SourceRef, and Scope == channel ID.
//
// # No-literals discipline
//
// Corpus/channel/user/text strings live as constants in mapping_test.go
// (fixChannelIDA, fixUserID, fixText, fixTsOther, …); this file reuses
// them symbolically and adds a small handful of event-only constants
// (workspace base URL, an edited-text ts, a couple of ignored subtypes)
// as named constants at the top. Test bodies stay literal-free.
//
// # Why not a separate file for BuildPermalink?
//
// BuildPermalink is the D1 URL-format helper Classify's Permalinker
// closes over. Its behaviour (leading 'p', dot-stripped ts, graceful
// empty output on blank inputs) IS the "constructed permalink format"
// the ticket enumerates in its acceptance criteria, so it lives with
// the classifier tests instead of a separate file.

import (
	"encoding/json"
	"strings"
	"testing"

	slackapi "github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"
)

// ---------------------------------------------------------------------
// Fixture constants — event-only. Corpus-adjacent literals (channel /
// user / text) come from mapping_test.go's fix* constants.
// ---------------------------------------------------------------------

const (
	// fixWorkspaceBaseURL is the workspace URL every NewPermalinker in
	// this file is constructed with. Trailing-slash-free so tests that
	// exercise the trimming behaviour keep control of the terminal
	// character; the trailing-slash case builds a second string inline.
	fixWorkspaceBaseURL = "https://example.slack.com"

	// fixEditOriginalTs is the ts on an EDIT event's INNER .message
	// field — i.e. the ORIGINAL post's ts. Deliberately distinct from
	// fixTsOther so a mapper that ever confused inner-vs-outer ts would
	// swap the wrong value into the composite external ID.
	fixEditOriginalTs = "1700000002.000300"

	// fixDeletedTs is the ts on a delete envelope's .deleted_ts field.
	// Distinct again so the delete assertions cannot false-pass by
	// accidentally matching an earlier fixture's ts.
	fixDeletedTs = "1700000003.000400"

	// Slack channel_type strings. Named so no test body types the raw
	// discriminator; the mapping between these and ChannelKind lives in
	// channelKindFor(), which we exercise indirectly here.
	slackChanTypeChannel = "channel"
	slackChanTypeIM      = "im"
	slackChanTypeMPIM    = "mpim"

	// Two subtypes from mapping.go's closed skip list. Enumerating two
	// (not one) is the "≥2 ignored subtypes" AC in the ticket.
	fixIgnoredSubtypeA = "channel_join"
	fixIgnoredSubtypeB = "pinned_item"

	// Slack's canonical message-subtype names for the edit / delete
	// envelopes. Named so the raw wire strings appear once each here.
	subtypeMessageChanged = "message_changed"
	subtypeMessageDeleted = "message_deleted"
)

// ---------------------------------------------------------------------
// Fixture constructors for socketmode / slackevents shapes.
// ---------------------------------------------------------------------

// wrapEvent builds the minimal socketmode.Event envelope Classify
// inspects. Only the fields Classify actually reads are populated;
// EventsAPIEvent.Type and Token are left blank because Classify's
// type-check is on the outer socketmode.EventType only.
func wrapEvent(inner *slackevents.MessageEvent) socketmode.Event {
	return socketmode.Event{
		Type: socketmode.EventTypeEventsAPI,
		Data: slackevents.EventsAPIEvent{
			InnerEvent: slackevents.EventsAPIInnerEvent{
				Type: "message",
				Data: inner,
			},
		},
	}
}

// plainInnerMessage builds a fresh (no-subtype) public-channel message
// envelope. Every other constructor deviates from this baseline. The
// values line up with mapping_test.go's plainMessage() so that
// end-to-end Classify + MapNewMessage assertions can reuse fixText etc.
func plainInnerMessage() *slackevents.MessageEvent {
	return &slackevents.MessageEvent{
		Type:        "message",
		User:        fixUserID,
		Text:        fixText,
		TimeStamp:   fixTsOther,
		Channel:     fixChannelIDA,
		ChannelType: slackChanTypeChannel,
	}
}

// editedInnerMessage builds a message_changed envelope. Slack's shape:
// the outer envelope carries channel + event_ts, and the NEW body sits
// on `.message` with the ORIGINAL ts. The classifier must unwrap that
// and hand MapEditedMessage a Message whose Ts is fixEditOriginalTs
// (original) and Text is fixEditText (new).
func editedInnerMessage() *slackevents.MessageEvent {
	return &slackevents.MessageEvent{
		Type:        "message",
		SubType:     subtypeMessageChanged,
		Channel:     fixChannelIDA,
		ChannelType: slackChanTypeChannel,
		// The outer envelope's own ts is the *event* ts, not the edited
		// post's ts. Using fixTsOther here (distinct from
		// fixEditOriginalTs on the inner) proves Classify reads the
		// inner ts, not the outer.
		TimeStamp: fixTsOther,
		Message: &slackapi.Msg{
			Type:      "message",
			User:      fixUserID,
			Text:      fixEditText,
			Timestamp: fixEditOriginalTs,
		},
	}
}

// deletedInnerMessage builds a message_deleted envelope.
func deletedInnerMessage() *slackevents.MessageEvent {
	return &slackevents.MessageEvent{
		Type:             "message",
		SubType:          subtypeMessageDeleted,
		Channel:          fixChannelIDA,
		ChannelType:      slackChanTypeChannel,
		TimeStamp:        fixTsOther,
		DeletedTimeStamp: fixDeletedTs,
	}
}

// skippedInnerMessage builds a system-event envelope with the given
// skipped subtype and no text — the shape Slack emits for join / topic
// / pinned_item etc.
func skippedInnerMessage(subtype string) *slackevents.MessageEvent {
	return &slackevents.MessageEvent{
		Type:        "message",
		SubType:     subtype,
		User:        fixUserID,
		TimeStamp:   fixTsOther,
		Channel:     fixChannelIDA,
		ChannelType: slackChanTypeChannel,
	}
}

// testPermalinker returns the NewPermalinker used across the tests.
// A single helper keeps the base URL centralised.
func testPermalinker() Permalinker {
	return NewPermalinker(fixWorkspaceBaseURL)
}

// ---------------------------------------------------------------------
// TestClassify_TableDriven exercises the tag-level branches: which
// envelope shape produces which Class. End-to-end mapping and metadata
// assertions live in the dedicated tests below so this one stays
// focused and its assertions stay uniform.
// ---------------------------------------------------------------------

func TestClassify_TableDriven(t *testing.T) {
	t.Parallel()

	// nonMessageEvent wraps a payload that ISN'T a *slackevents.MessageEvent.
	// The classifier must ClassIgnore it (Slack ships many events over
	// the same socket; the tail only wants `message`).
	nonMessageEvent := socketmode.Event{
		Type: socketmode.EventTypeEventsAPI,
		Data: slackevents.EventsAPIEvent{
			InnerEvent: slackevents.EventsAPIInnerEvent{
				Type: "reaction_added",
				// Any concrete type that is NOT *MessageEvent works.
				Data: &slackevents.AppMentionEvent{Type: "app_mention"},
			},
		},
	}

	cases := []struct {
		name      string
		ev        socketmode.Event
		wantClass EventClass
		// wantChID / wantKind are checked only when > "" / non-zero;
		// ClassIgnore for a non-EventsAPI envelope has no channel to
		// populate so leaving these empty means "don't check".
		wantChID string
		wantKind ChannelKind
	}{
		{
			name:      "non-EventsAPI socketmode event → ignore",
			ev:        socketmode.Event{Type: socketmode.EventTypeHello},
			wantClass: ClassIgnore,
		},
		{
			name:      "EventsAPI inner not a MessageEvent → ignore",
			ev:        nonMessageEvent,
			wantClass: ClassIgnore,
		},
		{
			name:      "plain message → new",
			ev:        wrapEvent(plainInnerMessage()),
			wantClass: ClassNew,
			wantChID:  fixChannelIDA,
			wantKind:  KindPublicChannel,
		},
		{
			name:      "message_changed → edit",
			ev:        wrapEvent(editedInnerMessage()),
			wantClass: ClassEdit,
			wantChID:  fixChannelIDA,
			wantKind:  KindPublicChannel,
		},
		{
			name:      "message_deleted → delete",
			ev:        wrapEvent(deletedInnerMessage()),
			wantClass: ClassDelete,
			wantChID:  fixChannelIDA,
			wantKind:  KindPublicChannel,
		},
		{
			name:      "ignored subtype A → ignore",
			ev:        wrapEvent(skippedInnerMessage(fixIgnoredSubtypeA)),
			wantClass: ClassIgnore,
			wantChID:  fixChannelIDA,
			wantKind:  KindPublicChannel,
		},
		{
			name:      "ignored subtype B → ignore",
			ev:        wrapEvent(skippedInnerMessage(fixIgnoredSubtypeB)),
			wantClass: ClassIgnore,
			wantChID:  fixChannelIDA,
			wantKind:  KindPublicChannel,
		},
		{
			name: "DM channel_type → ignore (defense in depth)",
			ev: func() socketmode.Event {
				m := plainInnerMessage()
				m.ChannelType = slackChanTypeIM
				return wrapEvent(m)
			}(),
			wantClass: ClassIgnore,
			wantChID:  fixChannelIDA,
			wantKind:  KindDM,
		},
		{
			name: "MPIM channel_type → ignore (defense in depth)",
			ev: func() socketmode.Event {
				m := plainInnerMessage()
				m.ChannelType = slackChanTypeMPIM
				return wrapEvent(m)
			}(),
			wantClass: ClassIgnore,
			wantChID:  fixChannelIDA,
			wantKind:  KindGroupDM,
		},
		{
			name: "message_changed missing inner message → ignore",
			ev: func() socketmode.Event {
				m := editedInnerMessage()
				m.Message = nil
				return wrapEvent(m)
			}(),
			wantClass: ClassIgnore,
			wantChID:  fixChannelIDA,
			wantKind:  KindPublicChannel,
		},
		{
			name: "message_deleted missing deleted_ts → ignore",
			ev: func() socketmode.Event {
				m := deletedInnerMessage()
				m.DeletedTimeStamp = ""
				return wrapEvent(m)
			}(),
			wantClass: ClassIgnore,
			wantChID:  fixChannelIDA,
			wantKind:  KindPublicChannel,
		},
		{
			name: "plain message with no text and no blocks → ignore",
			ev: func() socketmode.Event {
				m := plainInnerMessage()
				m.Text = ""
				return wrapEvent(m)
			}(),
			wantClass: ClassIgnore,
			wantChID:  fixChannelIDA,
			wantKind:  KindPublicChannel,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := Classify(tc.ev, testPermalinker())
			if got.Class != tc.wantClass {
				t.Fatalf("Class = %v, want %v", got.Class, tc.wantClass)
			}
			if tc.wantChID != "" && got.Channel.ID != tc.wantChID {
				t.Errorf("Channel.ID = %q, want %q", got.Channel.ID, tc.wantChID)
			}
			if tc.wantKind != "" && got.Channel.Kind != tc.wantKind {
				t.Errorf("Channel.Kind = %q, want %q", got.Channel.Kind, tc.wantKind)
			}
		})
	}
}

// ---------------------------------------------------------------------
// TestClassify_NewMessageEndToEnd wires Classify → MapNewMessage and
// asserts the full ingest.NewItem the dispatch layer will emit. This
// is where the ticket's "full metadata extraction including the
// constructed permalink format and scope=channel ID" AC lives.
// ---------------------------------------------------------------------

func TestClassify_NewMessageEndToEnd(t *testing.T) {
	t.Parallel()

	got := Classify(wrapEvent(plainInnerMessage()), testPermalinker())
	if got.Class != ClassNew {
		t.Fatalf("Class = %v, want ClassNew", got.Class)
	}

	// The classifier does not populate Channel.Name — that is a
	// dispatch-layer concern. Simulate the dispatch layer hydrating it
	// (from a conversations.info cache) so MapNewMessage produces the
	// same MetadataJSON.channel key the dispatch tests will assert.
	ch := got.Channel
	ch.Name = fixChannelNameA

	ev, ok, err := MapNewMessage(ch, got.Message)
	if err != nil || !ok {
		t.Fatalf("MapNewMessage: ok=%v err=%v", ok, err)
	}
	item := requireNewItem(t, ev)

	// Scope MUST be the channel ID: the ticket's phrasing "scope=channel
	// ID" is literal — Recall's dispatch groups items by scope.
	if item.Scope != fixChannelIDA {
		t.Errorf("Scope = %q, want channel ID %q", item.Scope, fixChannelIDA)
	}
	if item.Source != Source {
		t.Errorf("Source = %q, want %q", item.Source, Source)
	}
	if item.ExternalID != ExternalID(fixChannelIDA, fixTsOther) {
		t.Errorf("ExternalID = %q, want %q", item.ExternalID,
			ExternalID(fixChannelIDA, fixTsOther))
	}
	if item.Author != fixUserID {
		t.Errorf("Author = %q, want %q", item.Author, fixUserID)
	}
	if item.Text != fixText {
		t.Errorf("Text = %q, want %q", item.Text, fixText)
	}

	// Constructed permalink: exactly the D1 format. Assert both the
	// SourceRef and the metadata.permalink so a mapper that ever
	// dropped one but preserved the other is caught.
	wantPermalink := BuildPermalink(fixWorkspaceBaseURL, fixChannelIDA, fixTsOther)
	if wantPermalink == "" {
		t.Fatalf("test bug: BuildPermalink produced empty for non-empty inputs")
	}
	// Cross-check the format literal-free: leading 'p', ts with the
	// '.' removed, channel ID present, base URL prefix present.
	if !strings.HasPrefix(wantPermalink, fixWorkspaceBaseURL+"/archives/"+fixChannelIDA+"/p") {
		t.Errorf("BuildPermalink shape unexpected: %q", wantPermalink)
	}
	if strings.Contains(wantPermalink[len(fixWorkspaceBaseURL):], ".") {
		t.Errorf("BuildPermalink kept a '.' after the base URL: %q", wantPermalink)
	}
	if item.SourceRef != wantPermalink {
		t.Errorf("SourceRef = %q, want %q", item.SourceRef, wantPermalink)
	}

	meta := mustParseMeta(t, item.MetadataJSON)
	if got := meta["channel"]; got != fixChannelNameA {
		t.Errorf("metadata.channel = %v, want %q", got, fixChannelNameA)
	}
	if got := meta["author_user_id"]; got != fixUserID {
		t.Errorf("metadata.author_user_id = %v, want %q", got, fixUserID)
	}
	if got := meta["permalink"]; got != wantPermalink {
		t.Errorf("metadata.permalink = %v, want %q", got, wantPermalink)
	}
	// Absent subtype → metadata key must be OMITTED (not "" or null).
	if _, present := meta["subtype"]; present {
		t.Errorf("metadata.subtype present on a no-subtype message; blob=%s",
			item.MetadataJSON)
	}
}

// TestClassify_NewMessageNilPermalinker proves the "Permalinker is
// optional" contract: a nil builder yields an empty permalink and the
// event still ingests — matching the graceful-absence rule the mapping
// layer applies to other optional fields.
func TestClassify_NewMessageNilPermalinker(t *testing.T) {
	t.Parallel()

	got := Classify(wrapEvent(plainInnerMessage()), nil)
	if got.Class != ClassNew {
		t.Fatalf("Class = %v, want ClassNew", got.Class)
	}
	if got.Message.Permalink != "" {
		t.Errorf("Message.Permalink = %q, want empty (nil Permalinker)",
			got.Message.Permalink)
	}

	ch := got.Channel
	ch.Name = fixChannelNameA
	ev, ok, err := MapNewMessage(ch, got.Message)
	if err != nil || !ok {
		t.Fatalf("MapNewMessage: ok=%v err=%v", ok, err)
	}
	item := requireNewItem(t, ev)
	if item.SourceRef != "" {
		t.Errorf("SourceRef = %q, want empty", item.SourceRef)
	}
	meta := mustParseMeta(t, item.MetadataJSON)
	if got := meta["permalink"]; got != "" {
		t.Errorf("metadata.permalink = %v, want empty", got)
	}
}

// TestClassify_NewMessageDegradesGracefully proves the "absent optional
// fields degrade gracefully" AC: a plain message with no BotID / no
// Username / no ChannelType / no Blocks still classifies as ClassNew
// and produces a valid NewItem. The specific fields dropped here are
// the ones event.go inspects: Blocks (empty is fine — Text alone
// counts) and ChannelType (empty falls back to KindPublicChannel per
// channelKindFor).
func TestClassify_NewMessageDegradesGracefully(t *testing.T) {
	t.Parallel()

	m := plainInnerMessage()
	m.ChannelType = "" // absent channel_type → treated as public channel

	got := Classify(wrapEvent(m), testPermalinker())
	if got.Class != ClassNew {
		t.Fatalf("Class = %v, want ClassNew (absent channel_type should fall back)",
			got.Class)
	}
	if got.Channel.Kind != KindPublicChannel {
		t.Errorf("Channel.Kind = %q, want %q (fallback)",
			got.Channel.Kind, KindPublicChannel)
	}

	ch := got.Channel
	ch.Name = fixChannelNameA
	ev, ok, err := MapNewMessage(ch, got.Message)
	if err != nil || !ok {
		t.Fatalf("MapNewMessage: ok=%v err=%v", ok, err)
	}
	item := requireNewItem(t, ev)
	// No subtype field → key must be absent from metadata, not "" / null.
	meta := mustParseMeta(t, item.MetadataJSON)
	if _, present := meta["subtype"]; present {
		t.Errorf("metadata.subtype present but message had no subtype; blob=%s",
			item.MetadataJSON)
	}
}

// TestClassify_EditEndToEnd verifies that message_changed unwraps to
// the INNER ts (original) plus the NEW text, and that the resulting
// Edit event carries the composite external ID keyed to the original
// ts — so the sink can join it to the NewItem the tail stored earlier.
func TestClassify_EditEndToEnd(t *testing.T) {
	t.Parallel()

	got := Classify(wrapEvent(editedInnerMessage()), testPermalinker())
	if got.Class != ClassEdit {
		t.Fatalf("Class = %v, want ClassEdit", got.Class)
	}
	// Ts on the classified Message must be the ORIGINAL post's ts, not
	// the outer envelope's event ts. This is the whole point of the
	// unwrap; a regression here corrupts the ExternalID.
	if got.Message.Ts != fixEditOriginalTs {
		t.Errorf("Message.Ts = %q, want inner (original) ts %q",
			got.Message.Ts, fixEditOriginalTs)
	}
	if got.Message.Text != fixEditText {
		t.Errorf("Message.Text = %q, want new text %q",
			got.Message.Text, fixEditText)
	}
	// Subtype must be scrubbed from the inner Message that reaches
	// MapEditedMessage — otherwise the skip-list check inside the
	// mapper would treat the edit as a system event and drop it.
	if got.Message.Subtype != "" {
		t.Errorf("Message.Subtype = %q, want empty (edit is not a subtyped system event)",
			got.Message.Subtype)
	}

	ch := got.Channel
	ch.Name = fixChannelNameA
	ev, ok, err := MapEditedMessage(ch, got.Message)
	if err != nil || !ok {
		t.Fatalf("MapEditedMessage: ok=%v err=%v", ok, err)
	}
	edit := requireEdit(t, ev)
	wantExtID := ExternalID(fixChannelIDA, fixEditOriginalTs)
	if edit.ExternalID != wantExtID {
		t.Errorf("Edit.ExternalID = %q, want %q (must key on ORIGINAL ts)",
			edit.ExternalID, wantExtID)
	}
	if edit.NewText != fixEditText {
		t.Errorf("Edit.NewText = %q, want %q", edit.NewText, fixEditText)
	}
	if edit.Source != Source {
		t.Errorf("Edit.Source = %q, want %q", edit.Source, Source)
	}
}

// TestClassify_DeleteEndToEnd verifies that message_deleted carries the
// deleted_ts through into a KindDelete Event whose composite external
// ID matches the (channel, deleted_ts) pair. Symmetric to the edit
// case: this is the second half of the "sink joins on external ID"
// contract.
func TestClassify_DeleteEndToEnd(t *testing.T) {
	t.Parallel()

	got := Classify(wrapEvent(deletedInnerMessage()), testPermalinker())
	if got.Class != ClassDelete {
		t.Fatalf("Class = %v, want ClassDelete", got.Class)
	}
	if got.DeletedTs != fixDeletedTs {
		t.Errorf("DeletedTs = %q, want %q", got.DeletedTs, fixDeletedTs)
	}

	ch := got.Channel
	ch.Name = fixChannelNameA
	ev, ok, err := MapDeletedMessage(ch, got.DeletedTs)
	if err != nil || !ok {
		t.Fatalf("MapDeletedMessage: ok=%v err=%v", ok, err)
	}
	del := requireDelete(t, ev)
	wantExtID := ExternalID(fixChannelIDA, fixDeletedTs)
	if del.ExternalID != wantExtID {
		t.Errorf("Delete.ExternalID = %q, want %q", del.ExternalID, wantExtID)
	}
	if del.Source != Source {
		t.Errorf("Delete.Source = %q, want %q", del.Source, Source)
	}
}

// TestClassify_EditIgnoresPermalinker guards the design decision on
// event.go:120 — Classify does NOT invoke the Permalinker on an edit
// (the permalink is the same URL the original new-message stored, and
// mapping.MapEditedMessage does not read it). If a maintainer wires
// the Permalinker in on the edit branch, this test's sentinel closure
// records the call and the assertion fails.
func TestClassify_EditIgnoresPermalinker(t *testing.T) {
	t.Parallel()

	var calls int
	sentinel := Permalinker(func(channelID, ts string) string {
		calls++
		return ""
	})
	_ = Classify(wrapEvent(editedInnerMessage()), sentinel)
	if calls != 0 {
		t.Errorf("Permalinker called %d time(s) on edit; want 0", calls)
	}

	// And for a Delete, likewise.
	calls = 0
	_ = Classify(wrapEvent(deletedInnerMessage()), sentinel)
	if calls != 0 {
		t.Errorf("Permalinker called %d time(s) on delete; want 0", calls)
	}

	// Sanity: the Permalinker IS called on a new-message classification
	// (otherwise the "0 calls on edit" assertion above would false-pass
	// against a broken classifier that never calls Permalinker at all).
	calls = 0
	_ = Classify(wrapEvent(plainInnerMessage()), sentinel)
	if calls != 1 {
		t.Errorf("Permalinker called %d time(s) on new; want 1", calls)
	}
}

// ---------------------------------------------------------------------
// TestBuildPermalink pins the D1 URL format. The classifier tests
// above assert the shape indirectly; this test pins it directly so a
// regression in BuildPermalink surfaces without having to reason
// through Classify + MapNewMessage.
// ---------------------------------------------------------------------

func TestBuildPermalink(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		base    string
		channel string
		ts      string
		want    string
	}{
		{
			name:    "happy path",
			base:    fixWorkspaceBaseURL,
			channel: fixChannelIDA,
			ts:      fixTsOther,
			// Constructed literal-free: base + "/archives/" + channel +
			// "/p" + ts-with-dot-removed.
			want: fixWorkspaceBaseURL + "/archives/" + fixChannelIDA + "/p" +
				strings.Replace(fixTsOther, ".", "", 1),
		},
		{
			name:    "blank base URL → empty",
			base:    "",
			channel: fixChannelIDA,
			ts:      fixTsOther,
			want:    "",
		},
		{
			name:    "blank channel → empty",
			base:    fixWorkspaceBaseURL,
			channel: "",
			ts:      fixTsOther,
			want:    "",
		},
		{
			name:    "blank ts → empty",
			base:    fixWorkspaceBaseURL,
			channel: fixChannelIDA,
			ts:      "",
			want:    "",
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got := BuildPermalink(tc.base, tc.channel, tc.ts)
			if got != tc.want {
				t.Errorf("BuildPermalink(%q,%q,%q) = %q, want %q",
					tc.base, tc.channel, tc.ts, got, tc.want)
			}
		})
	}
}

// TestNewPermalinker_TrimsTrailingSlash proves that Slack's auth.test
// `URL` field (which SHIPS with a trailing slash) still yields a
// syntactically clean permalink — NewPermalinker trims exactly one
// trailing slash so the format string in BuildPermalink stays boring.
func TestNewPermalinker_TrimsTrailingSlash(t *testing.T) {
	t.Parallel()

	p := NewPermalinker(fixWorkspaceBaseURL + "/")
	got := p(fixChannelIDA, fixTsOther)
	want := BuildPermalink(fixWorkspaceBaseURL, fixChannelIDA, fixTsOther)
	if got != want {
		t.Errorf("NewPermalinker with trailing slash = %q, want %q", got, want)
	}
}

// TestNewPermalinker_BlankBaseYieldsEmpty pins the "operator warning,
// tail keeps ingesting" degradation path: a blank workspace URL from a
// failed auth.test must NOT produce a syntactically broken permalink.
func TestNewPermalinker_BlankBaseYieldsEmpty(t *testing.T) {
	t.Parallel()

	p := NewPermalinker("")
	if got := p(fixChannelIDA, fixTsOther); got != "" {
		t.Errorf("NewPermalinker(\"\") produced %q, want empty", got)
	}
}

// ---------------------------------------------------------------------
// Compile-time assertion the fixture wiring stays in sync with the
// slack-go types Classify inspects. If slack-go renames MessageEvent's
// DeletedTimeStamp or SubType fields in a future major bump, the
// package will stop compiling — cheaper failure mode than a silent
// classifier regression noticed weeks later.
// ---------------------------------------------------------------------

var _ = func() *slackevents.MessageEvent {
	// Reference the exact fields event.go dereferences, so a rename
	// upstream breaks compilation of the tests too.
	m := &slackevents.MessageEvent{}
	_ = m.SubType
	_ = m.DeletedTimeStamp
	_ = m.Message
	_ = m.Text
	_ = m.TimeStamp
	_ = m.ChannelType
	_ = m.User
	_ = m.BotID
	_ = m.Channel
	// json is imported for the mustParseMeta helper defined in
	// mapping_test.go; keep the import here obviously used so a future
	// editor removing the metadata assertions above doesn't accidentally
	// leave an unused import in this file.
	_ = json.RawMessage(nil)
	return m
}
