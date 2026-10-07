package slackconn

// User mentions (SR-5.5): the render step core runs for a message that
// is new to recall or whose raw text changed (ingest.MessageRenderer).
//
// Slack writes a user mention in a message's text as `<@ID>` or
// `<@ID|label>`, where ID is a user ID (U…, or W… for an Enterprise Grid
// user) and the label is the name Slack showed when the message was
// written. The render step replaces each with `@<current name>`, the
// user's current name from the directory, looking up a user the
// directory has no answer for through users.info before it returns, so
// the stored text carries the name. A mention whose user has no
// current name (a failed lookup, or a user with no name at all) keeps
// its raw text, label included; the label is a historical name and is
// never used. Channel links (`<#C…>`), special mentions (`<!here>`,
// `<!subteam^…>`) and every other part of the text are left as they
// are.
//
// The mentioned IDs are parsed from the raw text when the message is
// mapped (ingest.Message.MentionIDs), whether or not they render, so
// core records each mentioned poster on the item. Edits are decided on
// the raw text's hash, so a mentioned user's rename never re-renders a
// stored message: only a source edit does, seen by a later rescan
// (SR-5.4), which also retries a mention left raw.

import (
	"context"
	"regexp"
	"strings"

	"github.com/gabemahoney/recall/internal/ingest"
)

// mentionPattern matches a user mention: `<@`, a user ID, an optional
// `|label`, `>`. Slack escapes `<`, `>` and `&` in text, so a label
// holds no `>`.
var mentionPattern = regexp.MustCompile(`<@([UW][A-Z0-9]+)(?:\|[^>]*)?>`)

// mentionIDs returns the user IDs text mentions, each once, in order of
// first mention; nil when none.
func mentionIDs(text string) []string {
	var out []string
	seen := map[string]bool{}
	for _, m := range mentionPattern.FindAllStringSubmatch(text, -1) {
		if id := m[1]; !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

// RenderMessage renders m's raw text with each user mention as
// `@<current name>` (see the file comment). It returns "" when the text
// has no user mention (core then stores the raw text). A lookup refused
// for the token or cut short (abortsLookup) fails the message, so it is
// stored, rendered, in a later cycle rather than with a raw ID.
func (c *Connector) RenderMessage(ctx context.Context, m ingest.Message) (string, error) {
	ids := mentionIDs(m.Text)
	if len(ids) == 0 {
		return "", nil
	}
	names := make(map[string]string, len(ids))
	for _, id := range ids {
		name, err := c.userName(ctx, id)
		if err != nil {
			return "", err
		}
		if name = strings.TrimSpace(name); name != "" {
			names[id] = name
		}
	}
	return mentionPattern.ReplaceAllStringFunc(m.Text, func(mention string) string {
		id := mentionPattern.FindStringSubmatch(mention)[1]
		if name, ok := names[id]; ok {
			return "@" + name
		}
		return mention
	}), nil
}
