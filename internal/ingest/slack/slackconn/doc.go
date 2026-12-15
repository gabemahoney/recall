// Package slackconn is the Slack connector: an ingest.Connector
// for one `kind: slack` instance of connectors.yaml, reading Slack only
// through the Web API with a user token. It maps messages with the
// helpers of package slack, its parent directory: the closed skip list
// (slack.IsSkippedMessage), the external ID (slack.ExternalID) and ts
// parsing (slack.ParseTS). See History and threads.
//
// # Access
//
// The token comes from the secrets-file key the instance's token_key
// names, through a TokenProvider the caller (serve) supplies; this
// package reads no file and no environment variable. Before any request
// the token is checked structurally (CheckUserToken: the UserTokenPrefix
// `xoxp-` and nothing but visible ASCII after it); a missing key or a
// value of another shape is an `auth` failure whose detail names the key
// and never the value. Client.Authenticate then calls auth.test, and the
// owner's user ID it reports is kept in memory (Client.Owner,
// Connector.Owner) for the DM rule (see DMs). No user ID is ever
// configured or hard-coded. The token value appears in no error, log,
// health or status text.
//
// # The one path to Slack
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
//     client also holds the counts per method and per UTC minute until
//     they are taken (Client.TakeRequestCounts); the connector hands them
//     to the cycle runner (ingest.RequestCounter), which records them
//     durably at least once per cycle and at shutdown.
//   - Authentication: the token is read through the token provider
//     (serve's re-reads the secrets file at each read), checked
//     structurally and confirmed with auth.test at the first cycle, and
//     again only through Reauthenticate (ingest.Reauthenticator), which
//     the cycle runner calls at most once every 5 minutes after an auth
//     failure. No error or health detail carries the token.
//   - Pacing: each method is paced to at most half its tier floor
//     (Tier.Cap) in any one-minute window [t, t+1m) on the injectable
//     clock. A burst waits for room under the cap, so a cycle may stretch;
//     cycles never overlap. Every new client waits one RateWindow from
//     construction before sending any request, including auth.test.
//     Time elapsed before the first call counts toward that wait;
//     ordinary reauthentication does not restart it.
//   - Shared authentication: serve supplies one AuthWindow to every Slack
//     client, retained across connector rebuilds. Every auth.test attempt,
//     including retries and failures, also counts toward this window's
//     tier-derived cap, regardless of token or returned identity. Admission
//     reserves both windows together only when the creation deadline and
//     method hold also permit sending. A cancelled wait consumes neither;
//     other methods never use the shared window.
//   - Retry-After: an HTTP 429 holds that method on that client only,
//     until its Retry-After has elapsed on the clock; the limited call is
//     then retried, never skipped. Each 429 is reported to
//     ClientConfig.OnRateLimited as an *ingest.Error of class
//     rate_limited carrying the retry hint, and through the connector to
//     the cycle runner (ingest.RateLimitObserver), which shows the
//     instance as rate limited at once. A context that ends while a call
//     waits returns that error.
//   - Errors: every failure is an *ingest.Error of the closed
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
// # Conversations (channels)
//
// The included conversations are exactly the instance's channels
// allowlist. Each allowlisted ID is described by conversations.info:
// its current name and its kind, read only from the conversation's kind
// flags (is_im, is_mpim, is_private, is_channel, is_group), never from
// its ID prefix. An allowlisted ID that Slack reports as a 1:1 DM or a
// group DM is never listed and never read further; nor is one Slack
// reports as unavailable unless it was listed earlier in the process
// (then it stays listed with its last descriptor, so its own reads
// fail and its membership ages out). Either is the cycle's condition
// (CycleCondition, ingest.ConditionReporter): conversation_unavailable
// with a fixed detail that names no conversation, recorded as the
// instance's health state without failing the cycle, so the other
// conversations' ingest and the ingest path are unaffected. EndCycle
// reports nothing. DMs enter only through the DM rule below, never
// through the allowlist.
//
// # DMs
//
// With dm_include on (Config.DMInclude), Conversations lists, after the
// allowlisted channels, the token owner's 1:1 DMs that the DM rule
// selects (dms.go). Discovery is one users.conversations listing per
// cycle, asking for the 1:1 DM type only (never group DMs), through the
// Client like every request. A DM is included only when its other
// party P meets, in this order:
//
//  1. membership, from recall's own data and config, before any lookup
//     about P: P is a fresh current member of an allowlisted channel in
//     the runner's selection view (ingest.ConversationSelector; only
//     allowlisted conversations described as channels count, never a
//     DM's own membership), or P is on dm_bots_add;
//  2. dm_bots_only is unset, or P is on it (an empty list admits no
//     one);
//  3. P's bot flag is true; an unknown flag is not a bot.
//
// The bot flag is the stored one from the view when known; otherwise
// users.info is asked, and only for a P past condition 1, whatever
// condition 2 says (so DMBotsOnlyExcluded can name an otherwise
// qualifying bot that dm_bots_only leaves out). Selection asks about
// each partner once after each full poster refresh, through the
// directory of names (so one answer also serves the cycle's later
// lookups); a failed lookup keeps the last known flag (unknown when
// none). A selection lookup never becomes a poster report by itself:
// Posters reports only the IDs the runner requests. A lookup that says nothing about P (abortsLookup) fails
// Conversations, so no included flag changes that cycle. users.info
// answers is_bot tri-state (UserInfo.BotFlag): an absent is_bot is
// unknown, never false.
//
// The bots dm_bots_only leaves out whose DM would otherwise be included
// (DMBotsOnlyExcluded) are the connector's list warning (ListExcluded,
// ingest.ListExclusionReporter): after each successful listing the
// runner records them in the instance's health, and status shows their
// number to every caller and their poster IDs to admin only.
// They get no descriptor, membership or poster report.
//
// The owner's self-DM, group DMs, DMs without the owner and every DM
// the rule does not select are never listed, so they get no
// descriptor, membership, message or poster report. An included DM is
// described as kind dm with no name; its membership is exactly its two
// parties, reported complete without a request; history, backfill,
// threads, D, skipped messages, the fetched count, mentions and
// external IDs follow the channel path. The rule is applied afresh
// every cycle, so a DM whose partner stops qualifying is no longer
// listed, and the runner's deselection applies (nothing is deleted).
// Because the view is built before the cycle's membership refresh, a
// channel member's DM is first listed from the cycle after the
// channel's first membership snapshot.
//
// # History and threads
//
// Messages map to contract messages as mapping.go describes: the ID is
// the ts, the external ID channelID:ts (slack.ExternalID), a reply's
// thread root its thread_ts, a root's its own ts. Skipped messages
// (slack.IsSkippedMessage: the closed skip list and the no-content rule)
// are never emitted, so they are the only messages left out of the
// fetched count.
//
// Each Fetch is one step of a walk over history (history.go): one
// conversations.history page, bounded by explicit oldest and latest
// timestamps, newest first; or every conversations.replies page of one
// queued thread. The cursor holds the walk, so a restart resumes it
// with no gap, and never holds a Slack paging cursor.
//
//   - Backfill (a conversation with no cursor): the walk reads the full
//     history and queues every thread parent it finds, whatever its age,
//     for all its replies. Roots inside the thread horizon get a thread
//     mark. The newest history ts it read becomes the conversation's
//     high-water mark, and CaughtUp ends the backfill.
//   - Every later cycle (a steady-state pass): the walk re-reads the
//     newest D (thread_reread_window), extended back to the high-water
//     mark when that is older (catch-up after downtime). It emits only
//     messages recall has not fetched: top-level messages newer than
//     the high-water mark, with all their replies; replies newer than a
//     root's mark, fetched only for a parent inside D whose
//     latest_reply moved past the mark (or that has replies and no
//     mark, as a message that gains its first reply: core re-keys it
//     as a root, which is not an edit); and a reply also sent to the
//     channel whose root lies before D, unless the root's mark covers
//     it. It never re-delivers a message recall fetched, so an edit or
//     delete is not seen here: that is the trailing rescan's (below). A
//     parent older than D is not followed by the pass (inside the
//     horizon, the band re-read below follows it), and the marks of
//     roots older than the horizon are pruned: replies to them are not
//     tracked after backfill, the documented horizon gap.
//
// A root's mark is the newest reply fetched in its thread, skipped
// replies included (a thread whose newest reply is a skip-list or
// file-only message would otherwise be fetched again every cycle). When
// a whole-thread fetch finds no reply as new as the parent's
// latest_reply (those replies were deleted) or Slack no longer has the
// thread (thread_not_found), the mark is that latest_reply, for the
// same reason; no reply up to it exists to store. It is returned with
// the page that emits the replies before it, and the runner records it
// only after that page is stored, so it never passes a reply recall
// could store and has not. Thread state is read through
// core (ingest.ThreadTracker, ingest.ThreadState); this package never
// sees the store.
//
// # Trailing rescan
//
// With rescan_window and rescan_period set (Config.RescanWindow,
// Config.RescanPeriod; serve always sets both), each included
// conversation whose backfill is complete, channels and included DMs
// alike, is rescanned once per rescan_period on the injected clock
// (rescan.go). The schedule is held in memory; the first rescan after
// the process starts follows the conversation's first steady-state
// pass. The rescan runs in the cycle's polling step, after that cycle's
// steady-state pass of the same conversation, as further Fetch steps,
// so the runner's auth stop, the ingest gate and the per-conversation
// isolation cover it, and every request goes through the counted,
// paced Client and appears in the per-method counts.
//
// It re-reads the conversation's history over the window, and the
// replies inside the window of every thread whose root is inside the
// thread horizon and either has thread state whose latest fetched reply
// is inside the window (parents older than the window included) or was
// found by the rescan's history pages. It re-delivers every message and
// reply it reads that the connector does not skip, so core's raw-text
// hash decides edits (an unchanged one queues nothing), and it reports
// each range it read completely as an ingest.PresenceReport, so core
// deletes the stored messages and replies no longer there. A parent
// Slack now serves as a tombstone is skipped, so it is absent from its
// top-level range and its item is deleted, while its replies are kept;
// a thread Slack reports as gone (thread_not_found) is an empty thread
// range, not a conversation error. Edits and deletes older than the
// window, and replies under parents beyond the horizon, are never
// rescanned. A step interrupted by an error, a gate refusal or a page
// core could not store reports nothing for its unfinished part, and
// the rescan is finished in a later cycle. A history page on which
// Slack says it has more but sends no message inside the bounds ends
// the rescan's history pass without reporting the part not yet read,
// which the next rescan reads again.
//
// # Older band fallback
//
// When D is shorter than the horizon, the part of the horizon older
// than D (the band) is re-read once per rescan_period, on the rescan's
// per-conversation schedule (band.go): the band re-read starts with each
// rescan and its steps run before the rescan's. It re-reads the
// history between the start of the horizon and the start of D and
// fetches the replies of every thread there whose latest_reply moved
// past its mark, emitting only what recall has not fetched and moving
// the marks as the per-cycle pass does, so a late reply to a parent in
// the band is findable within the rescan period plus one cycle. It
// sends no presence report and re-delivers nothing, so edits and
// deletes in the band are never picked up there. With D equal to the
// horizon, or with no rescan (both rescan settings zero), it sends no
// request. The connector never changes D, the horizon or the pacing: a
// configuration whose re-reads exceed the budget still runs.
//
// # Posters, attribution and mentions
//
// Poster reports come from users.info for a user ID and bots.info for a
// bot ID (B…) (posters.go). A user's name follows the precedence
// display name, then real name, then username, skipping empty and
// whitespace-only values (none is an unknown name); is_bot gives the bot
// flag and deleted gives gone. A bot ID is reported with the bot's name,
// the bot flag true and gone from its deleted flag. A failed user
// lookup reports nothing for that ID: never a made-up name or flag. A
// failed bot lookup still reports the bot ID with the bot flag true
// (the B prefix is Slack's own type tag), no name and gone unknown. A
// name embedded in a message (its user_profile, a mention's label) is
// never used.
//
// The answers form an in-memory directory of current names, which the
// author and mention steps read. An ID is looked up only when the
// directory has no answer for it (once per ID while the process runs)
// or at a full poster refresh, which looks every requested ID up again
// so a rename shows from that refresh on. A failed lookup is not
// repeated within the cycle. Steady state therefore costs a users.info
// or bots.info request only for an ID new to the directory, and one per
// known poster per poster refresh period.
//
// A message's author (mapping.go): its `user` when set, even with a
// `bot_id` too; for a message with only a `bot_id`, the bot's user when
// bots.info reports one, else the bot ID itself (poster
// `<instance>:B…`, reported with the bot flag true); for a message
// with neither, which is not skipped and so is fetched and stored like
// any other, UnattributedAuthor. Its author name at ingest is the
// author's current name in the directory when the connector emits it,
// so a backfilled message carries the name at backfill time, never an
// embedded profile; a failed lookup leaves it absent, never a raw ID.
//
// Mentions (mentions.go): the connector is an ingest.MessageRenderer.
// Core calls RenderMessage only for a message that is new to recall or
// whose raw text changed, and keeps hashing the raw text; the step
// renders each `<@U…>` or `<@U…|label>` as `@<current name>`, looking up
// an unknown user through users.info first, and leaves the raw mention
// only when the user has no name (a failed lookup). The mentioned IDs
// travel in ingest.Message.MentionIDs. A renamed mentioned poster
// therefore causes no edit, no re-render and no lookup.
//
// A lookup that fails for a reason that says nothing about the ID (the
// token refused, Slack or the network failing, rate limited, the call
// cut short) fails the page that carries the message instead, so it is
// fetched again in a later cycle: an author or a rendered text, once
// stored, is not revisited. In a poster refresh it fails the whole
// Posters call with its class, so the runner keeps the observed posters
// and retries the refresh (a full one included) next cycle.
//
// # Membership
//
// Membership is read with conversations.members, following its paging
// cursor to the last page, and reported complete (membership.go). A
// failure on any page reports nothing: the runner records a failed
// snapshot attempt with its class and leaves the rows unchanged.
//
// # Package rules
//
// The package imports nothing from internal/store and reads no
// file and no environment variable: its token provider, base URL and
// clock are passed in. Every Slack call, the rescan's included, goes
// through Client.
package slackconn
