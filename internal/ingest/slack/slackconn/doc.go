// Package slackconn implements one Slack connector instance with ordered bot
// Readers. Each Reader has a secrets-file key, lazy TokenProvider and Client.
// The connector reads no file or environment variable itself.
//
// # Readers and authentication
//
// CheckBotToken accepts only xoxb- followed by nonempty visible ASCII.
// Authenticate requires user_id and team_id; the runner's TenantBinder binds
// the first successful workspace before any non-auth request. A different
// workspace is tenant_mismatch and its foreign identity is not reported.
// CredentialReports returns the configured Readers in order, with safe state,
// identity, duplicate_of and needed_scope metadata. Tokens stay in providers
// and their own clients' Authorization headers; redirects are refused.
//
// StartCycle attempts every Reader on startup. Accepted tokens are reused;
// credential failures retry no sooner than ingest.AuthRetryInterval. Other
// authentication/listing failures last for the cycle. StartCycle and
// Reauthenticate select the first usable copy of each identity; later copies
// stay idle as duplicates. A different key taking over a previously owned
// identity waits a full RateWindow from admission, including earlier-key and
// held-auth recovery. Unchanged owners incur no new wait. [Reader authentication]
// covers identity changes, duplicate promotions and forgotten ownership;
// all preserve per-key history, holds and counts.
// A failed Reauthenticate permits transient recovery at its next auth retry
// boundary, since the auth-blocked runner cannot reach StartCycle meanwhile.
//
// When every non-duplicate Reader fails, the instance reports auth if all are
// credential failures, otherwise the first non-credential failure in order.
// The error is latched through EndCycle. If authentication holds leave no
// usable Reader, the current call waits for the earliest hold, authenticates
// that Reader and resumes. Duplicates are not promoted within a call.
//
// # Requests and pacing
//
// Every request goes through the selected Reader's Client, counted once at
// transport entry by Reader key, method and UTC minute. TakeRequestCounts
// drains all clients. Methods are auth.test, users.conversations,
// conversations.members, conversations.history, conversations.replies,
// users.info and bots.info; every other method is refused before sending.
//
// Each client's cap is Tier.Cap in every half-open RateWindow. Production
// creation adds one full window before any request. Serve reads the
// [creation-wait test seam] and supplies ClientConfig.StartWait; this package
// reads no environment. All clients also share the scheduler's
// AuthWindow for auth.test, including across instances and rebuilds. Admission
// reserves both windows until transport observation. These pacing waits
// never trigger failover. The tier table supplies caps and verification date.
//
// HTTP 429 and ratelimited set a hold on that Reader's method, notify the
// rate-limit observer once and return immediately. Retry-After gives integer
// seconds; a missing or unusable value means one minute. Holds survive cycles,
// never shorten, and prevent sends and counts until expiry. A usable Reader
// reports rate_limited for a limit this cycle or a live hold;
// later Failing or duplicate states take precedence. See [counted and paced]
// and [Reader choice and failover] for hold and routing policy.
//
// # Discovery and routing
//
// Conversations lists all four conversation types, including archived ones,
// with each usable Reader. Only complete paged listings contribute to the
// union; repeated cursors fail that Reader's listing. The first listing in
// configuration order supplies each descriptor, classified by kind flags.
// Channels carry names; DMs and group DMs do not. Ordinary deselection after
// cutover_purge.state=done retains stored history. Removing a configured Reader
// before then can allow a pending purge to delete conversations only it saw;
// leaving a revoked or failing Reader configured instead prevents an exhaustive
// listing. See [Cutover data and purge]. This package writes or deletes no
// store rows.
// Held listings are skipped if another completes; if none completes, the call
// waits for the earliest hold and restarts incomplete listings from page one.
//
// ConversationsExhaustive is true only after a successful call in which every
// non-duplicate Reader was usable and completely listed, including empty
// listings. Failed or incomplete Readers prevent it; unrelated method holds
// do not. The answer resets on cycle/call entry and connector reconstruction;
// later membership withdrawals leave the successful call's answer intact.
//
// Membership and each Fetch step choose among usable Readers whose complete
// current-cycle listing contains the conversation. Highest 64-bit FNV-1a of
// subject, one NUL byte and Reader key wins; ties retain configuration order.
// Each Fetch invocation retains its Reader until a credential failure,
// conversation exclusion or method hold requires the next eligible Reader.
// Membership uses the same order. A 1:1 DM reports the Reader identity and
// caller-relative partner without a request, deduplicated for a self-DM.
// Other memberships are paged to completion.
//
// On history, replies and members, channel_not_found, not_in_channel,
// access_denied, channel_is_limited_access,
// method_not_supported_for_channel_type, ekm_access_denied and
// team_access_not_granted exclude that Reader from the conversation for the
// cycle. The first two also withdraw its membership evidence. The last two
// are credential failures only on auth.test and users.conversations.
// thread_not_found retains the empty-thread meaning described below.
// Network, HTTP 5xx, undecodable and internal-code conversation failures end
// the step without failover. With usable Readers but no conversation candidate,
// the step returns conversation_unavailable, or rate_limited if only holds
// prevent it. Conversation methods never wait for a hold.
//
// History failover keeps timestamp bounds. A replies or membership exchange
// restarts from page one with its replacement Reader, discarding the abandoned
// attempt. Slack paging cursors stay within the token's exchange; failed steps
// return no partial messages, cursor progress, marks or presence evidence.
//
// Directory lookups use the same ranking by looked-up ID among all usable
// Readers. All Readers share one directory and per-cycle failed-ID cache.
// A lookup changes no Fetching Reader; only credential failure or a lookup
// method hold permits lookup failover. Posters waits for the earliest hold
// when all candidates are held; Fetch author and mention lookups return
// rate_limited immediately in that case.
// Message mapping and the version-1 cursor remain independent of Reader key.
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
// When D is shorter than the horizon, the band between them is re-read on
// the rescan's schedule, before its steps. New replies are nominally findable
// within a rescan period plus one cycle, assuming cycles fit their interval.
// The band emits no presence reports and provides no general edit/delete scan.
// Channel-broadcast replies and threads revisited by a resumed band can be
// re-delivered; changed text is then applied as an edit. [Older band fallback]
// defines the bounds, emission rules and timing. With D equal to the horizon,
// or both rescan settings zero, it sends no request. The connector never
// changes D, the horizon or pacing to fit a budget.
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
// so a rename shows from that refresh on. An answered failed lookup, including
// subject errors, undecodable data and internal codes, is not repeated within
// the cycle and preserves any previous directory answer. Steady state costs
// a users.info or bots.info request only for an ID new to the directory, and
// one per known poster per poster refresh period.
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
// A lookup transport failure (network or HTTP 5xx), cancellation, or exhausted
// Reader recovery is not cached as a failed ID. It fails the page, so it is
// fetched again in a later cycle: an author or a rendered text, once
// stored, is not revisited. In a poster refresh it fails the whole
// Posters call with its class, so the runner keeps the observed posters
// and retries the refresh (a full one included) next cycle.
//
// # Membership
//
// Channel and group-DM membership is read with conversations.members,
// following its paging cursor to the last page, and reported complete
// (membership.go). A failure after permitted failover reports nothing: the
// runner records a failed snapshot attempt with its class and leaves the rows unchanged.
// For 1:1 DMs, see Discovery and routing above.
//
// # Package rules
//
// The package imports nothing from internal/store and reads no
// file and no environment variable: its token provider, base URL and
// clock are passed in. Every Slack call, the rescan's included, goes
// through Client.
//
// [Reader authentication]: https://github.com/gabemahoney/recall/blob/main/docs/architecture/ingester-slack.md#reader-authentication
// [creation-wait test seam]: https://github.com/gabemahoney/recall/blob/main/docs/operator/serve.md#slack-client-creation-wait
// [counted and paced]: https://github.com/gabemahoney/recall/blob/main/docs/architecture/ingester-slack.md#one-client-counted-and-paced
// [Reader choice and failover]: https://github.com/gabemahoney/recall/blob/main/docs/architecture/ingester-slack.md#reader-choice-and-failover
// [Cutover data and purge]: https://github.com/gabemahoney/recall/blob/main/docs/operator/setup.md#cutover-data-and-purge
// [Older band fallback]: https://github.com/gabemahoney/recall/blob/main/docs/architecture/ingester-slack-history.md#older-band-fallback
package slackconn
