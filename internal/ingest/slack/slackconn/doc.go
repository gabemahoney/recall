// Package slackconn is the Slack connector (SR-5): an ingest.Connector
// for one `kind: slack` instance of connectors.yaml, reading Slack only
// through the Web API with a user token. It is separate from the legacy
// Socket Mode tail (package slack, its parent directory): it shares no
// code path, token or variable with it, and RECALL_SLACK_APP_TOKEN,
// RECALL_SLACK_BOT_TOKEN and RECALL_SLACK_TOKEN play no part in it.
//
// # Access (SR-5.1)
//
// The token comes from the secrets-file key the instance's token_key
// names, through a TokenProvider the caller (serve) supplies; this
// package reads no file and no environment variable. Before any request
// the token is checked structurally (CheckUserToken: the UserTokenPrefix
// `xoxp-` and nothing but visible ASCII after it); a missing key or a
// value of another shape is an `auth` failure whose detail names the key
// and never the value. Client.Authenticate then calls auth.test, and the
// owner's user ID it reports is kept in memory (Client.Owner,
// Connector.Owner) for the DM rule of a later Epic. No user ID is ever
// configured or hard-coded. The token value appears in no error, log,
// health or status text.
//
// # The one path to Slack (SR-5.2)
//
// Every Slack request goes through one Client, which is what makes the
// request accounting exact by construction:
//
//   - Methods: the client calls only the methods of the tier table
//     (Tiers): auth.test, conversations.history, conversations.replies,
//     conversations.members, conversations.info, users.info, bots.info
//     and users.conversations. Any other method is refused before a
//     request is sent. Polling only: no Socket Mode, no Events API.
//   - Counting: every HTTP request is counted per method at the
//     transport, whatever the answer (ok, a Slack error, a 429, a 5xx or
//     a network failure), retries included (Client.Counts,
//     ClientConfig.OnRequest). Nothing is counted per conversation. The
//     counts are held in memory; persisting them is the caller's.
//   - Pacing: each method is paced to at most its tier floor
//     (Tier.Floor) in any one-minute window [t, t+1m) on the injectable
//     clock. A burst waits rather than exceeds the floor, so a cycle may
//     stretch; cycles never overlap. The steady-state target of half the
//     floor (Tier.SteadyTarget) is a measured budget, not something the
//     pacer enforces.
//   - Retry-After: an HTTP 429 holds that method, and only that method,
//     until its Retry-After has elapsed on the clock; the limited call is
//     then retried, never skipped. Each 429 is reported to
//     ClientConfig.OnRateLimited as an *ingest.Error of class
//     rate_limited carrying the retry hint. A context that ends while a
//     call waits returns that error.
//   - Errors: every failure is an *ingest.Error of Epic 9's closed
//     classes (ErrorCodeClasses documents the mapping): invalid,
//     revoked, expired or missing-auth tokens, missing scopes and
//     inactive accounts are auth; a conversation that is not found, not
//     joined or not accessible is conversation_unavailable; network
//     failures and 5xx answers are source_unavailable; an answer that
//     does not decode is malformed_source; anything else is internal.
//     The detail names the method and Slack's error code, never source
//     data.
//
// The tier table is the one place a rate is written down; see Tiers for
// the verification date.
//
// # Conversations (SR-5.3, channels)
//
// The included conversations are exactly the instance's channels
// allowlist. Each allowlisted ID is described by conversations.info:
// its current name and its kind, read only from the conversation's kind
// flags (is_im, is_mpim, is_private, is_channel, is_group), never from
// its ID prefix. An allowlisted ID that Slack reports as a 1:1 DM or a
// group DM is never listed and never read further; nor is one Slack
// reports as unavailable unless it was listed earlier in the process
// (then it stays listed with its last descriptor, so its own reads
// fail and its membership ages out). Either is reported from EndCycle
// as conversation_unavailable with a fixed detail, after any rate limit
// seen in the cycle.
//
// Messages, membership and posters are not read yet (later Tasks of
// Epic 19): Fetch returns a page that makes no progress, Membership
// fails with class internal, and Posters reports nothing.
//
// # Package rules
//
// The package imports nothing from internal/store (SR-4.1) and reads no
// file and no environment variable: its token provider, base URL and
// clock are passed in. Later Slack work (DM discovery, rescans) lives
// here too, and calls Slack only through Client.
package slackconn
