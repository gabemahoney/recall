package slack

// Socket Mode `message` event classification (E13 t3.o7w.jy.75.rd).
//
// # What this file owns
//
// A pure, transport-adjacent normalization step that turns a single
// socketmode.Event (a raw envelope off the WebSocket) into one of four
// outcomes:
//
//   - Ignore: the envelope is not a Slack `message` event, or its
//     subtype is on mapping.go's closed skip list (channel_join,
//     channel_topic, …).
//   - New: a fresh message. Carries the normalized slack.Channel /
//     slack.Message pair the existing MapNewMessage consumes.
//   - Edit: a message_changed envelope. Slack nests the new body under
//     `.message` and the original ts under `.message.ts`; the classifier
//     unwraps that and hands MapEditedMessage a normalized Message with
//     `Ts = original ts` and `Text = new text` so the ExternalID lookup
//     lines up with the item the tail already stored on the original
//     new-message event.
//   - Delete: a message_deleted envelope. Slack carries the tombstoned
//     ts on `.deleted_ts` and the enclosing envelope's `.channel` names
//     the container. Both flow into MapDeletedMessage.
//
// # Design decision D1: permalink construction (no chat.getPermalink)
//
// The ticket pins D1: permalinks are BUILT from the canonical Slack URL
// format, not fetched. Format:
//
//	https://<workspace>.slack.com/archives/<CHANNEL>/p<ts-without-dot>
//
// The workspace base URL (`https://<workspace>.slack.com/`) is the one
// piece the classifier cannot invent — it is per-workspace and only
// discoverable via auth.test. Passing a base URL to every Classify call
// would push that responsibility onto every caller (the tail, the future
// gap-repair reconciler); instead the classifier takes a Permalinker,
// a small function type the dispatch layer wires from a lazy auth.test
// probe on the shared *slack.Client (see client.go WorkspaceURL). A nil
// Permalinker is legal — the classified event carries an empty permalink
// and the sink stores an empty SourceRef — the same graceful-absence
// rule the mapping layer applies to other optional fields. That keeps
// unit tests (event_test.go) free of any workspace-URL plumbing.
//
// # Testability seam
//
// Classify is a pure function of (socketmode.Event, Permalinker). Tests
// construct socketmode.Event values with fabricated
// slackevents.EventsAPIEvent payloads and assert the resulting
// EventClass + normalized Message/Channel — no network, no *slack.Client
// dependency.

import (
	"strings"

	"github.com/slack-go/slack/slackevents"
	"github.com/slack-go/slack/socketmode"
)

// EventClass is the classifier's outcome tag. The zero value is
// ClassIgnore so a caller that forgets to check the tag defaults to
// dropping the event — the safe direction for an unmapped envelope.
type EventClass int

const (
	// ClassIgnore says the envelope is not something the tail should
	// dispatch (non-message event, skipped subtype, DM channel_type,
	// missing content on a bot_message, etc.). Dispatch drops silently.
	ClassIgnore EventClass = iota
	// ClassNew says a fresh message should be dispatched via
	// MapNewMessage → ingest.KindNewItem.
	ClassNew
	// ClassEdit says an edit should be dispatched via
	// MapEditedMessage → ingest.KindEdit. Message carries the ORIGINAL
	// ts (external-ID basis) plus the NEW text.
	ClassEdit
	// ClassDelete says a delete should be dispatched via
	// MapDeletedMessage → ingest.KindDelete. DeletedTs carries the ts
	// of the removed message.
	ClassDelete
)

// Permalinker constructs a canonical Slack permalink for a
// (channelID, ts) pair. Implementations should return "" when they
// cannot resolve the workspace base URL — an empty permalink degrades
// gracefully through mapping.buildMetadata and MapNewMessage, matching
// the "never drop an event for a missing OPTIONAL field" rule.
//
// The signature is deliberately a function type rather than an interface
// so tests can pass a literal closure and the tail wires a lazily
// initialized closure over Client.WorkspaceURL.
type Permalinker func(channelID, ts string) string

// Classified is the classifier's return shape. Exactly the fields the
// dispatch layer needs to call the correct mapping.go entry point:
//
//   - ClassNew   → dispatch calls MapNewMessage(Channel, Message).
//   - ClassEdit  → dispatch calls MapEditedMessage(Channel, Message).
//   - ClassDelete→ dispatch calls MapDeletedMessage(Channel, DeletedTs).
//   - ClassIgnore→ dispatch drops the envelope.
//
// Channel.Name is deliberately left empty here: name resolution is a
// dispatch-layer concern (conversations.info cache) that the classifier
// has no business performing. Channel.ID and Channel.Kind ARE populated
// so the dispatch layer's DM defense-in-depth check can run without a
// second lookup on the transport payload.
type Classified struct {
	Class   EventClass
	Channel Channel
	Message Message
	// KindDefinite is true when Channel.Kind was determined from a
	// non-empty payload channel_type ("channel" / "group" / "im" /
	// "mpim"), false when the classifier had to fall back to a default
	// because the raw envelope did not carry the field. The dispatch
	// layer treats a non-DM Kind as trustworthy for its
	// defense-in-depth DM guard ONLY when KindDefinite is true — an
	// event that fails channel-name resolution AND was defaulted to
	// public would otherwise create a DM-leak vector (the operator
	// error is: a DM ever reaches the tail with no channel_type; the
	// safe direction is to drop, not to admit).
	KindDefinite bool
	DeletedTs    string
}

// Classify inspects a raw socketmode.Event and returns a Classified
// outcome. It never returns an error: an envelope the classifier does
// not recognise is a legitimate ClassIgnore (Slack ships many event
// types on the Events API socket; this tail only cares about `message`).
//
// The permalink builder is applied ONLY on ClassNew — Slack edits carry
// the original ts on the inner message, so the permalink on an edit is
// the SAME URL the original new-message event already stored on the
// item's SourceRef; recomputing it into the edit payload adds nothing
// (mapping.MapEditedMessage does not read Message.Permalink). Deletes
// have no text and no permalink slot.
func Classify(ev socketmode.Event, permalink Permalinker) Classified {
	if ev.Type != socketmode.EventTypeEventsAPI {
		return Classified{Class: ClassIgnore}
	}
	outer, ok := ev.Data.(slackevents.EventsAPIEvent)
	if !ok {
		return Classified{Class: ClassIgnore}
	}
	msg, ok := outer.InnerEvent.Data.(*slackevents.MessageEvent)
	if !ok {
		return Classified{Class: ClassIgnore}
	}
	return classifyMessageEvent(msg, permalink)
}

// classifyMessageEvent is the payload-level classifier, factored out so
// tests can drive it with a *slackevents.MessageEvent directly without
// having to fabricate an outer socketmode.Event wrapper each time.
func classifyMessageEvent(msg *slackevents.MessageEvent, permalink Permalinker) Classified {
	if msg == nil {
		return Classified{Class: ClassIgnore}
	}
	kind, kindDefinite := channelKindFor(msg.ChannelType)
	ch := Channel{
		ID:   msg.Channel,
		Kind: kind,
	}
	// Defense in depth: mapping.go also refuses DM/MPDM, but classifying
	// here lets the dispatch layer skip the disallow-list read and the
	// conversations.info round trip on a channel we already know we will
	// never emit for.
	if ch.Kind.IsDM() {
		return Classified{Class: ClassIgnore, Channel: ch, KindDefinite: kindDefinite}
	}

	switch msg.SubType {
	case "message_changed":
		// Slack shape: outer envelope carries channel + event_ts; inner
		// `.message` carries the NEW body and the ORIGINAL ts. Recall's
		// external ID pins to the original ts, so the mapping layer sees
		// a Message whose Ts is the original.
		if msg.Message == nil {
			return Classified{Class: ClassIgnore, Channel: ch, KindDefinite: kindDefinite}
		}
		inner := msg.Message
		out := Message{
			Type:    inner.Type,
			Subtype: "", // The edit itself is not a subtyped system event.
			User:    inner.User,
			BotID:   inner.BotID,
			Text:    inner.Text,
			// slack-go's MessageEvent.Message is *slack.Msg whose ts
			// field is named Timestamp (not TimeStamp — the outer
			// MessageEvent's spelling). mapping.MapEditedMessage uses
			// this to build the ExternalID against the original ts.
			Ts: inner.Timestamp,
			// Blocks omitted: mapping.MapEditedMessage does not read
			// them, and slack.Msg's Blocks would not JSON-round-trip
			// trivially into our json.RawMessage alias. Text is enough.
		}
		return Classified{Class: ClassEdit, Channel: ch, Message: out, KindDefinite: kindDefinite}

	case "message_deleted":
		if msg.DeletedTimeStamp == "" {
			return Classified{Class: ClassIgnore, Channel: ch, KindDefinite: kindDefinite}
		}
		return Classified{Class: ClassDelete, Channel: ch, DeletedTs: msg.DeletedTimeStamp, KindDefinite: kindDefinite}
	}

	// Anything else with a subtype is either a closed-skip-list system
	// event (channel_join, channel_topic, …) or a bot_message / file
	// share etc. mapping.go's IsSkippedSubtype is the authoritative
	// filter; classify defers to it so the two files agree on the list.
	if msg.SubType != "" && IsSkippedSubtype(msg.SubType) {
		return Classified{Class: ClassIgnore, Channel: ch, KindDefinite: kindDefinite}
	}

	// Missing text AND missing blocks = no indexable content. mapping.go
	// also drops this, but classifying it as Ignore here spares the
	// dispatch layer a conversations.info call and a disallow-list read
	// for a message it would immediately drop.
	if strings.TrimSpace(msg.Text) == "" && len(msg.Blocks.BlockSet) == 0 {
		return Classified{Class: ClassIgnore, Channel: ch, KindDefinite: kindDefinite}
	}

	out := Message{
		Type:    msg.Type,
		Subtype: msg.SubType,
		User:    msg.User,
		BotID:   msg.BotID,
		Text:    msg.Text,
		Ts:      msg.TimeStamp,
	}
	if permalink != nil {
		out.Permalink = permalink(msg.Channel, msg.TimeStamp)
	}
	return Classified{Class: ClassNew, Channel: ch, Message: out, KindDefinite: kindDefinite}
}

// channelKindFor maps Slack's `channel_type` string on a MessageEvent
// to the ChannelKind mapping.go operates on. Slack occasionally emits
// "mim" (mistyped in older docs) instead of "mpim" for group DMs; both
// are treated as KindGroupDM out of paranoia.
//
// The second return reports whether the mapping was DEFINITIVE — i.e.
// the raw payload carried one of the recognised channel_type strings.
// A missing / unknown channel_type defaults to KindPublicChannel with
// definite=false; the dispatch layer uses that flag to refuse to admit
// the event when downstream resolution also fails, so a DM-with-missing-
// channel_type can never land as a "public" ingest.
func channelKindFor(channelType string) (ChannelKind, bool) {
	switch channelType {
	case "channel":
		return KindPublicChannel, true
	case "group":
		return KindPrivateChannel, true
	case "im":
		return KindDM, true
	case "mpim", "mim":
		return KindGroupDM, true
	default:
		return KindPublicChannel, false
	}
}

// BuildPermalink renders the canonical Slack permalink for a
// (workspaceBaseURL, channelID, ts) triple, matching D1's format:
//
//	<workspaceBaseURL>/archives/<CHANNEL>/p<ts-without-dot>
//
// The workspaceBaseURL is expected WITHOUT a trailing slash
// (e.g. "https://acme.slack.com"). Slack's auth.test response .URL
// field ships with a trailing slash; NewPermalinker below trims it so
// the format string stays boring.
//
// A blank workspaceBaseURL or blank ts yields "" so the caller stores
// an empty SourceRef rather than a syntactically broken URL. Blank
// channelID also yields "" — an unresolvable channel is not a link.
func BuildPermalink(workspaceBaseURL, channelID, ts string) string {
	if workspaceBaseURL == "" || channelID == "" || ts == "" {
		return ""
	}
	// Slack's permalink uses the ts with the '.' removed, prefixed 'p'.
	pts := strings.Replace(ts, ".", "", 1)
	return workspaceBaseURL + "/archives/" + channelID + "/p" + pts
}

// NewPermalinker returns a Permalinker that formats every call with the
// given workspace base URL. Passing "" is legal — every call returns ""
// and MapNewMessage stores an empty permalink, which is preferable to
// hard-failing when auth.test cannot resolve the workspace URL. The
// operator sees the warning line the dispatch wiring logs; the tail
// keeps ingesting rather than sitting idle behind a blocked probe.
func NewPermalinker(workspaceBaseURL string) Permalinker {
	base := strings.TrimRight(workspaceBaseURL, "/")
	return func(channelID, ts string) string {
		return BuildPermalink(base, channelID, ts)
	}
}
