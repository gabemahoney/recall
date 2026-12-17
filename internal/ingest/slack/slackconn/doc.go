// Package slackconn implements one Slack connector instance with ordered bot
// Readers, counted and paced clients, and a shared poster directory. It reads
// history and threads, rescans for edits and deletes, and renders mentions.
// Tokens, base URL and clock are injected; the package reads no files or
// environment variables and imports nothing from internal/store.
//
// See [Slack connector architecture] for authentication, routing, pacing,
// posters and membership, and [Slack history architecture] for message mapping,
// cursors, thread marks, the trailing rescan and older-band fallback.
//
// [Slack connector architecture]: https://github.com/gabemahoney/recall/blob/main/docs/architecture/ingester-slack.md
// [Slack history architecture]: https://github.com/gabemahoney/recall/blob/main/docs/architecture/ingester-slack-history.md
package slackconn
