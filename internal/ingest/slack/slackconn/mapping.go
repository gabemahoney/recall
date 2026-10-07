package slackconn

// Slack messages to contract messages (SR-5.4, SR-1.3, SR-4.5).
//
// One history or replies message maps to at most one ingest.Message:
//
//   - skipped (slack.IsSkippedMessage: a subtype on the closed skip list,
//     or neither text nor blocks, as in a file-only post): no message.
//     Skipped messages are never emitted, so they never reach the
//     fetched count, and they are the only messages left out of it;
//   - otherwise a MessageNew whose ID is the ts, whose conversation is
//     the channel's native ID, whose timestamp is parsed from the ts and
//     whose Text is the raw source text. The item's external ID is
//     channelID:ts, composed by slack.ExternalID (Connector.ExternalID).
//     The author and the author name at ingest are resolved through
//     the directory (Connector.attribute, below); the mentioned user
//     IDs are parsed from the raw text (mentionIDs, mentions.go);
//   - the thread root is thread_ts when it differs from the ts (a
//     reply). A message whose thread_ts equals its ts is a root, keyed
//     by its own ts (ThreadRootID = ts), including a parent Slack marks
//     with thread_ts only after its first reply (the late root; core
//     re-keys it when that reply is stored). No thread_ts: no root.
//
// A reply also sent to the channel (a broadcast) is the same message in
// conversations.history and conversations.replies: the same ts, so the
// same ID and external ID, and core's idempotency stores it once
// whichever response carries it.
//
// A ts or thread_ts that does not parse is malformed_source for the
// conversation, never a panic; the detail names the method, never the
// value.

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/gabemahoney/recall/internal/ingest"
	"github.com/gabemahoney/recall/internal/ingest/slack"
)

// apiMessage is the part of a conversations.history or
// conversations.replies message the connector reads.
type apiMessage struct {
	Type        string          `json:"type"`
	Subtype     string          `json:"subtype"`
	TS          string          `json:"ts"`
	ThreadTS    string          `json:"thread_ts"`
	ReplyCount  int             `json:"reply_count"`
	LatestReply string          `json:"latest_reply"`
	User        string          `json:"user"`
	BotID       string          `json:"bot_id"`
	Text        string          `json:"text"`
	Blocks      json.RawMessage `json:"blocks"`
}

// skipped reports whether m is a message recall never ingests
// (slack.IsSkippedMessage, the one definition).
func (m apiMessage) skipped() bool {
	return slack.IsSkippedMessage(slack.Message{Type: m.Type, Subtype: m.Subtype, User: m.User, BotID: m.BotID, Text: m.Text, Blocks: m.Blocks, Ts: m.TS})
}

// isReply reports whether m replies to another message: its thread_ts
// names a root other than itself.
func (m apiMessage) isReply() bool { return m.ThreadTS != "" && m.ThreadTS != m.TS }

// isParent reports whether m is a top-level message with replies: the
// root of a thread whose replies conversations.replies serves.
func (m apiMessage) isParent() bool {
	return !m.isReply() && (m.ReplyCount > 0 || m.LatestReply != "" || m.ThreadTS == m.TS && m.ThreadTS != "")
}

// slackTS is a parsed Slack ts: seconds and microseconds since the
// epoch. Slack writes six fractional digits; more are truncated to
// microseconds, fewer are padded. Two ts compare by value, whatever
// their spelling.
type slackTS struct {
	raw    string
	micros int64
}

// parseSlackTS parses a ts. ok is false for anything that is not
// digits, optionally followed by '.' and digits.
func parseSlackTS(raw string) (slackTS, bool) {
	t, err := slack.ParseTS(raw)
	if err != nil {
		return slackTS{}, false
	}
	sec, frac, _ := strings.Cut(raw, ".")
	if sec == "" || strings.TrimLeft(sec, "0123456789") != "" || strings.TrimLeft(frac, "0123456789") != "" {
		return slackTS{}, false
	}
	return slackTS{raw: raw, micros: t.UnixMicro()}, true
}

// time returns the ts as a UTC time.
func (t slackTS) time() time.Time { return time.UnixMicro(t.micros).UTC() }

// formatTS renders a time as a Slack ts with six fractional digits.
func formatTS(t time.Time) string {
	us := t.UnixMicro()
	sec, frac := us/1_000_000, us%1_000_000
	if frac < 0 {
		sec, frac = sec-1, frac+1_000_000
	}
	return strconv.FormatInt(sec, 10) + "." + fmt.Sprintf("%06d", frac)
}

// tsMicros parses a ts known to be well formed (one the connector wrote
// into its cursor); a malformed one reads as 0.
func tsMicros(raw string) int64 {
	if raw == "" {
		return 0
	}
	t, ok := parseSlackTS(raw)
	if !ok {
		return 0
	}
	return t.micros
}

// malformedTS is the malformed_source failure of an unparseable ts in a
// method's answer. The value is never echoed.
func malformedTS(method string) *ingest.Error {
	return &ingest.Error{Class: ingest.ClassMalformedSource, Detail: method + ": malformed message ts"}
}

// mapMessage maps one message of conversation channelID from method's
// answer, with its author and author name at ingest (attribute). ok is
// false for a skipped message. A malformed ts or thread_ts is a
// malformed_source error; an error of a lookup that says nothing about
// the author (abortsLookup) is returned as is, so the page is fetched
// again later rather than stored with a guessed author.
func (c *Connector) mapMessage(ctx context.Context, method, channelID string, m apiMessage) (ingest.Message, bool, error) {
	msg, ok, err := mapMessage(method, channelID, m)
	if err != nil || !ok {
		return msg, ok, err
	}
	if msg.AuthorID, msg.AuthorName, err = c.attribute(ctx, m); err != nil {
		return ingest.Message{}, false, err
	}
	return msg, true, nil
}

// attribute resolves a message's author and its author name at ingest
// (SR-5.5, SR-9.2): the connector's current name for the author now,
// from the directory, looked up when the directory has none, and never
// a name embedded in the message. "" means none (no name, or a failed
// lookup); the name is never a raw ID.
//
//   - `user` set: the author is that user, whether or not `bot_id` is
//     set too (an app posting for a user);
//   - only `bot_id`: bots.info, once per bot ID while the directory
//     holds it. When it reports a user, the author is that user, with
//     the user's name; otherwise (no user, or a failed lookup) the
//     author is the bot ID, with the bot's name when bots.info answered;
//   - neither: the author is UnattributedAuthor, with no name. The
//     message is not on the skip list, so it is fetched and stored
//     like any other (SR-5.4), and never fails its conversation
//     (SR-4.3).
func (c *Connector) attribute(ctx context.Context, m apiMessage) (authorID, authorName string, err error) {
	switch {
	case m.User != "":
		name, err := c.userName(ctx, m.User)
		return m.User, name, err
	case m.BotID != "":
		b, ok, err := c.bot(ctx, m.BotID, false)
		if err != nil {
			return "", "", err
		}
		if !ok {
			return m.BotID, "", nil
		}
		if b.UserID != "" {
			name, err := c.userName(ctx, b.UserID)
			return b.UserID, name, err
		}
		return m.BotID, b.Name, nil
	}
	return UnattributedAuthor, "", nil
}

// mapMessage maps one message without its author (see the method of
// the same name): ID, conversation, timestamp, raw text, thread root
// and mentioned IDs. ok is false for a skipped message.
func mapMessage(method, channelID string, m apiMessage) (msg ingest.Message, ok bool, err error) {
	ts, valid := parseSlackTS(m.TS)
	if !valid {
		return ingest.Message{}, false, malformedTS(method)
	}
	if m.ThreadTS != "" {
		if _, valid := parseSlackTS(m.ThreadTS); !valid {
			return ingest.Message{}, false, malformedTS(method)
		}
	}
	if m.skipped() {
		return ingest.Message{}, false, nil
	}
	msg = ingest.Message{
		Kind:           ingest.MessageNew,
		ConversationID: channelID,
		ID:             m.TS,
		Timestamp:      ts.time(),
		Text:           m.Text,
		MentionIDs:     mentionIDs(m.Text),
	}
	switch {
	case m.isReply():
		msg.ThreadRootID = m.ThreadTS
	case m.ThreadTS == m.TS:
		msg.ThreadRootID = m.TS
	}
	return msg, true, nil
}
