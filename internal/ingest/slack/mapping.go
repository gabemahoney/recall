package slack

// Slack message → ingest.Event mapping.
//
// # Callers
//
//   - The Slack connector (internal/ingest/slack/slackconn) uses the
//     message-level helpers: IsSkippedMessage (the one definition of a
//     message recall never ingests), ExternalID and ParseTS.
//   - The eval harness (test/eval/harness, test/eval/cmd/score-probe)
//     and the backlog perf tool (test/perf/backlog) load their corpora
//     through MapNewMessage.
//   - testkit names Source when it seeds items of source "slack".
//
// The functions are transport-free and pure: no HTTP, no cursors, no
// rate limits, no clocks. Input is a normalized Slack message struct
// plus a Channel context; output is an ingest.Event (or a "skip"
// signal).
//
// # Canonical shape (PM decision, ticket t3.o7w.ve.78.gs)
//
//   - Source        : "slack" (the constant Source below).
//   - Scope         : the channel ID; channel-id is the stable key.
//   - ExternalID    : channelID + ":" + ts. The ts alone is only per-
//                     channel unique — a naive "ts" external ID would
//                     collide across channels the moment two messages
//                     happened to share a timestamp bucket.
//   - Timestamp     : parsed from ts (Slack's "1699999999.123456"
//                     seconds-since-epoch float).
//   - Author        : the user field (Slack user ID). Human-readable
//                     name resolution is a separate concern; recall
//                     stores IDs and looks names up at display time.
//   - SourceRef     : the message permalink (stable, deep-linkable).
//   - Text          : verbatim message text. No formatting applied.
//   - MetadataJSON  : JSON object with, at minimum: channel name,
//                     author user ID, subtype (present ONLY when the
//                     source message carries one), permalink. Extra
//                     keys are allowed; missing subtype means the key
//                     is omitted, never emitted as "" or null — that
//                     is a hard requirement of the acceptance criteria.
//
// # Skip list (PM decision, enumerated verbatim)
//
// The skip list is CLOSED. Only these subtypes are skipped as
// non-content system events:
//
//	channel_join, channel_leave, channel_topic, channel_purpose,
//	channel_name, channel_archive, channel_unarchive, pinned_item,
//	unpinned_item, tombstone
//
// Anything else — including bot_message when it carries text or blocks
// — IS ingested. bot_message with neither text nor blocks (a rare
// pathological shape) is skipped because it would produce an empty
// item, which the FTS index has no use for.
//
// # DM / MPDM
//
// MapNewMessage never produces an ingest.Event from a DM (im) or
// group-DM (mpim) channel.

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
)

// Source is the canonical source identifier for Slack items.
const Source = "slack"

// ChannelKind discriminates channel container types. The values are
// the strings Slack itself uses on channel objects, so a caller can
// json-unmarshal them directly.
type ChannelKind string

const (
	// KindPublicChannel is a public workspace channel (Slack "channel").
	KindPublicChannel ChannelKind = "channel"
	// KindPrivateChannel is a private group / channel (Slack "group").
	KindPrivateChannel ChannelKind = "group"
	// KindDM is a direct message (Slack "im"). MapNewMessage never
	// produces events from DMs.
	KindDM ChannelKind = "im"
	// KindGroupDM is a multi-party DM (Slack "mpim"). MapNewMessage
	// never produces events from group DMs.
	KindGroupDM ChannelKind = "mpim"
)

// IsDM reports whether a ChannelKind is a DM or group-DM — the two
// container types MapNewMessage never produces events from.
func (k ChannelKind) IsDM() bool { return k == KindDM || k == KindGroupDM }

// Channel is the minimal context every mapping function needs about
// the container the message came from. Callers build it once per
// channel from their own data (the eval harness from its corpus
// records, the perf tool from its generated plan) and pass it
// per-message.
type Channel struct {
	// ID is the Slack channel ID (e.g. "C0123ABCD").
	ID string
	// Name is the human-readable channel name (no leading '#'). Used
	// only for metadata; recall's scope key is the ID.
	Name string
	// Kind is the container type. If IsDM() the mapper refuses to emit.
	Kind ChannelKind
}

// Message is the normalized Slack message the mapper operates on.
// Field names and JSON tags match Slack's REST/Events API shape so a
// caller can json.Unmarshal a raw Slack message envelope directly.
//
// Only the fields the mapping actually reads are declared. Callers may
// unmarshal into a wider struct and populate the extra fields — that
// is fine, ingestion does not depend on them.
type Message struct {
	// Type is Slack's outer type discriminator (always "message" for
	// what we care about). Preserved for callers that json-unmarshal
	// straight into this struct.
	Type string `json:"type,omitempty"`
	// Subtype distinguishes system-event messages from user messages.
	// Empty means "plain user message".
	Subtype string `json:"subtype,omitempty"`
	// User is the author's Slack user ID. Empty for bot_message.
	User string `json:"user,omitempty"`
	// BotID is set on bot_message; used only to fill the author when
	// User is empty so a bot post is still attributable.
	BotID string `json:"bot_id,omitempty"`
	// Username is the display name Slack renders for bot messages.
	// Not used as author identity (BotID is), only in metadata.
	Username string `json:"username,omitempty"`
	// Text is the verbatim message body.
	Text string `json:"text,omitempty"`
	// Blocks is the Block Kit payload. The mapper does not render
	// them; their presence lets a bot post with no top-level text
	// still count as content.
	Blocks json.RawMessage `json:"blocks,omitempty"`
	// Ts is the Slack timestamp string ("1699999999.123456"). It is
	// per-channel unique — the ExternalID composes it with channel ID.
	Ts string `json:"ts,omitempty"`
	// Permalink is the stable deep link. The caller resolves it via
	// chat.getPermalink and passes it in; the mapper stores it as
	// SourceRef and inside metadata.
	Permalink string `json:"permalink,omitempty"`
}

// hasContent reports whether the message carries anything that could
// be indexed. A message with neither text nor blocks is useless to
// recall regardless of subtype.
func (m Message) hasContent() bool {
	return strings.TrimSpace(m.Text) != "" || len(m.Blocks) > 0
}

// skippedSubtypes is the closed enumeration from the PM decision.
// Membership is the ONLY skip criterion for subtyped messages; adding
// entries is a PM-level change, not an implementation detail.
var skippedSubtypes = map[string]struct{}{
	"channel_join":      {},
	"channel_leave":     {},
	"channel_topic":     {},
	"channel_purpose":   {},
	"channel_name":      {},
	"channel_archive":   {},
	"channel_unarchive": {},
	"pinned_item":       {},
	"unpinned_item":     {},
	"tombstone":         {},
}

// isSkippedSubtype reports whether a Slack message subtype is one of
// the enumerated non-content system events recall drops. Callers outside
// the package use IsSkippedMessage, which applies it.
func isSkippedSubtype(subtype string) bool {
	_, ok := skippedSubtypes[subtype]
	return ok
}

// IsSkippedMessage reports whether a message is one recall never
// ingests: its subtype is on the closed skip list (isSkippedSubtype),
// or it has no content (neither text nor blocks, as in a file-only
// post). It is the one definition of a skipped message, shared by
// MapNewMessage and the Slack connector (internal/ingest/slack/
// slackconn), whose fetched count leaves out exactly these messages
// (SR-5.4, SR-2.2). The DM guard is not part of it: that is a property
// of the channel, not of the message.
func IsSkippedMessage(m Message) bool {
	return isSkippedSubtype(m.Subtype) || !m.hasContent()
}

// ExternalID composes the recall-side external identifier from a
// channel ID and a Slack ts. Kept a named helper so MapNewMessage and
// the Slack connector format the key identically — a divergence here
// silently splits an item's history in two.
func ExternalID(channelID, ts string) string {
	return channelID + ":" + ts
}

// ParseTS converts a Slack "1699999999.123456" timestamp string to a
// time.Time in UTC, as MapNewMessage does. A ts that does not parse is
// an error.
func ParseTS(ts string) (time.Time, error) { return parseTs(ts) }

// parseTs converts a Slack "1699999999.123456" timestamp string to a
// time.Time in UTC. Slack timestamps are seconds since the Unix epoch
// with microsecond precision expressed as a decimal string; we parse
// them without importing a Slack SDK.
func parseTs(ts string) (time.Time, error) {
	if ts == "" {
		return time.Time{}, fmt.Errorf("slack: empty ts")
	}
	secStr, fracStr, hasFrac := strings.Cut(ts, ".")
	sec, err := strconv.ParseInt(secStr, 10, 64)
	if err != nil {
		return time.Time{}, fmt.Errorf("slack: bad ts %q: %w", ts, err)
	}
	var nsec int64
	if hasFrac && fracStr != "" {
		// Pad or truncate the fractional part to 9 digits so we can
		// read it directly as nanoseconds. Slack ships 6 digits today
		// but the format allows more; treat anything past ns as noise.
		if len(fracStr) < 9 {
			fracStr = fracStr + strings.Repeat("0", 9-len(fracStr))
		} else if len(fracStr) > 9 {
			fracStr = fracStr[:9]
		}
		nsec, err = strconv.ParseInt(fracStr, 10, 64)
		if err != nil {
			return time.Time{}, fmt.Errorf("slack: bad ts frac %q: %w", ts, err)
		}
	}
	return time.Unix(sec, nsec).UTC(), nil
}

// author returns the identity string recall stores as NewItem.Author.
// For a normal user message it is the Slack user ID. For a bot post
// with no user field the bot ID is used so the item is still
// attributable to something stable. Empty means unknown.
func (m Message) author() string {
	if m.User != "" {
		return m.User
	}
	return m.BotID
}

// buildMetadata renders the metadata blob to a compact JSON string.
// The subtype key is emitted ONLY when the message actually carries
// one — the acceptance criterion is explicit that an absent subtype
// must NOT round-trip as "" or null. json.Marshal on a map with
// conditional keys is the simplest way to guarantee that.
func buildMetadata(ch Channel, m Message) (string, error) {
	meta := map[string]any{
		"channel":        ch.Name,
		"author_user_id": m.User,
		"permalink":      m.Permalink,
	}
	if m.Subtype != "" {
		meta["subtype"] = m.Subtype
	}
	b, err := json.Marshal(meta)
	if err != nil {
		return "", fmt.Errorf("slack: marshal metadata: %w", err)
	}
	return string(b), nil
}

// MapNewMessage turns a fresh Slack message into an ingest.Event of
// kind KindNewItem. It returns ok=false when the message is skipped —
// either because the channel is a DM/MPDM (never mapped), the subtype
// is on the closed skip list, or the message has no indexable content.
// A non-nil error indicates a malformed message (unparseable ts,
// metadata marshal failure); the caller should log and drop it rather
// than retry.
//
// The tri-state (event, ok, err) return lets a caller walk a corpus in
// one uniform loop.
func MapNewMessage(ch Channel, m Message) (ingest.Event, bool, error) {
	if ch.Kind.IsDM() {
		return ingest.Event{}, false, nil
	}
	if IsSkippedMessage(m) {
		return ingest.Event{}, false, nil
	}
	ts, err := parseTs(m.Ts)
	if err != nil {
		return ingest.Event{}, false, err
	}
	meta, err := buildMetadata(ch, m)
	if err != nil {
		return ingest.Event{}, false, err
	}
	item := ingest.NewItem{
		Source:       Source,
		ExternalID:   ExternalID(ch.ID, m.Ts),
		Scope:        ch.ID,
		Timestamp:    ts,
		Author:       m.author(),
		SourceRef:    m.Permalink,
		Text:         m.Text,
		MetadataJSON: meta,
	}
	return ingest.Event{Kind: ingest.KindNewItem, NewItem: &item}, true, nil
}
