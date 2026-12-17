# Ingester: the Slack connector

Part of the ingester architecture ([ingester.md](ingester.md)). This file covers
Reader access, routing, posters, membership and mentions. Message,
cursor, history, thread and rescan semantics live in
[ingester-slack-history.md](ingester-slack-history.md); operator settings are in
[slack-connector.md](../operator/slack-connector.md).

---

## 1k. The Slack connector

A `kind: slack` instance reads one Slack workspace through ordered bot
**Readers**. Each Reader has a secrets-file Key, a lazy token provider and its
own counted, paced client. The connector,
[`internal/ingest/slack/slackconn`](../../internal/ingest/slack/slackconn/doc.go),
reads no file or environment variable; [serve](../../internal/serve/connectors.go)
constructs it with token providers, a base URL and a clock. It imports nothing
from `internal/store` and writes or deletes no store rows. Web API polling and
durable cursors provide catch-up with only outbound HTTPS ([Reader model, D82](ingester-decisions.md#D82)).

### Configuration

`readers` is a required, nonempty, ordered list of secrets-file keys. Keys must
be valid, non-admin, unique within the instance and unshared across Slack
instances, including disabled entries. Loader rules and removed-key errors
are in [connectors.md](../operator/connectors.md#instances); there is no
conversation allowlist.

The remaining Slack keys are `thread_horizon`, `thread_reread_window`,
`rescan_window` and `rescan_period`. The positive reread window defaults to
and cannot exceed the horizon. The rescan window and period are independently
positive (defaults 7 days and 15 minutes); serve always enables the rescan.
Their history behavior is [documented separately](ingester-slack-history.md).
Each bot uses its own app's [Reader scopes](../operator/setup.md#reader-scopes).

### Reader authentication

Serve supplies each Reader's provider, which re-reads that Key with every
secrets-file load check at each authentication of that Reader. Before sending,
`CheckBotToken` requires `xoxb-` followed by nonempty visible ASCII. Missing or
rejected credentials and wrong shapes fail locally as `auth`. The token's
only use is that Reader client's `Authorization` header; requests are POSTs
and redirects are refused. Errors and reports never contain token values.

`StartCycle` attempts every Reader on startup. `auth.test` must return both
`user_id` and `team_id`. Before any non-auth request, the connector calls the
runner's [Tenant binder](ingester-core.md#tenant-binding); the first successful
workspace becomes the instance's immutable Tenant. A different workspace is
`tenant_mismatch`, and its foreign poster identity is not reported.

Accepted tokens are reused. Credential failures retry no sooner than
`ingest.AuthRetryInterval` (five minutes); transient authentication or listing
failures last for the cycle and retry at the next cycle. An auth-blocked
runner whose reauthentication fails transiently can retry it at its next
authentication boundary. The state meanings, including credential versus
transient failures, are defined once in the
[Reader-state table](../operator/availability.md#reader-states).

At each new cycle or reauthentication, the first usable Reader in configuration
order for an identity works; later copies are idle duplicates. There is no
duplicate promotion within a call. `CredentialReports` returns every configured
Reader in order, with safe state, identity, `duplicate_of` and `needed_scope`
metadata.

When a different Reader Key takes over an identity previously owned in this
connector, its next request waits a full minute from lifecycle admission,
regardless of when the old owner sent. This includes an earlier key recovering
from a credential or transient failure, a key missing at startup, and admission
after an authentication hold. Duplicate promotion and a changed authenticated
identity also impose a full-minute wait. Rechecking an unchanged owner does
not restart its wait. If bounded in-memory ownership history no longer proves
the previous owner, admission waits conservatively for the full minute.

These waits preserve each key's send history, method holds and request counts.
They are pacing only: they create no Failing or `rate_limited` state.

A healthy Reader keeps the instance working. Only when every non-duplicate
Reader is Failing does the connector return an instance-wide failure: `auth`
if all are credential states, otherwise the first non-credential failure in
configuration order. The result is latched through `EndCycle`. Authentication
holds are recoverable, not Failing: if none is usable, the current call waits
for the earliest auth hold, authenticates that Reader and resumes. The generic
[runner retry and health rules](ingester-core.md#authentication-failures) then
apply to total failure.

<a id="one-client-counted-and-paced"></a>

### One client per Reader, counted and paced

All requests use the sending Reader's client. The fixed method set and
tier floors are defined once by `slackconn.Tiers`, with their verification
date in `TiersVerified`. Only `auth.test`, `users.conversations`,
`conversations.members`, `conversations.history`, `conversations.replies`,
`users.info` and `bots.info` are allowed; other methods are refused before
sending. The operator's budget arithmetic is in
[Rate limits](../operator/slack-connector.md#rate-limits).

- **Fixed charging:** every sent attempt counts once at transport entry,
  whatever its result, including authentication, retries, 429, 5xx and network
  failure. Counts retain the sending Reader Key, method and UTC minute;
  failover never transfers a charge. `TakeRequestCounts` drains all clients
  for the runner's [durable accounting](ingester-core.md#request-accounting).
- **Per-client cap:** `Tier.Cap()` is half the method's tier floor in every
  rolling half-open one-minute window. Every sent attempt consumes room.
  Waiting reserves admission until transport entry; an unsent cancelled
  reservation consumes no room. Ordinary cap waits never cause failover.
  UTC-minute and hourly observations do not define the cap.
- **Start deadline:** in production, every request, including authentication,
  waits until one minute after client construction. This covers serve startup and
  recovered-panic rebuilds. Elapsed time counts; ordinary reauthentication
  does not reset the deadline, history or holds. Tests can shorten only this
  creation wait through the [test seam](../operator/serve.md#slack-client-creation-wait).
  Serve reads the seam and supplies `ClientConfig.StartWait`; the connector
  reads no environment variable.
- **Shared authentication window:** every `auth.test` also needs room under
  the same cap in one process-wide `AuthWindow`, shared across Readers,
  instances and rebuilds. Admission reserves both windows together without
  consuming peer capacity while waiting. The window stores send times, not
  identities or tokens; other methods remain independently paced. Its
  lifetime belongs to the [serve scheduler](ingester-serve.md#what-serve-runs).
- **Method holds:** HTTP 429 or decoded `ratelimited` sets a hold on that
  Reader's method, notifies the observer once and returns `rate_limited`
  immediately. `Retry-After` is integer seconds (zero valid); absent, malformed,
  negative or overflowing values mean one minute. A hold never shortens,
  survives cycle boundaries and prevents sends and counts until expiry.
  Refusing a held call sends no new observation. A usable Reader reports
  `rate_limited` if it met a limit this cycle or still has a live hold;
  Failing and duplicate states take precedence.

#### Cycle timing

`cycle_interval` schedules starts, not a maximum duration. An overrun starts
the next cycle at once. Pacing, hold waits or a whole-thread Fetch can delay
membership refresh, polling and rescans; the backfill budget is checked only
between Fetch calls. Nominal latency assumes cycles fit the interval.
Actual membership age controls [visibility](read-path-visibility.md#the-visible-set),
so even valid interval settings can leave data
[admin-only](read-path-visibility.md#admin-only) during a long cycle.

### Which conversations

Each usable Reader's `users.conversations` call pages to the end over
`public_channel,private_channel,mpim,im`, with archived conversations included.
A **Reader Listing** contributes only when every page succeeds and every
descriptor is valid; repeated paging cursors fail it. Incomplete listings
contribute no conversation or routing evidence.

`Conversations` returns the union of complete Reader Listings, deduplicated
by conversation ID, in configuration/listing order. The first listing in
configuration order supplies the descriptor. Slack's kind flags determine the
kind, never the ID prefix; only channels carry names. A shared conversation
is fetched once. Membership and history requests use only Readers whose
complete current-cycle listing includes that conversation.

A held listing is skipped when another Reader completes, producing a
successful partial union. If none completes, listing waits for the earliest
hold and retries incomplete listings from page one. Authentication/listing
failures mark that Reader, leaving healthy peers working; cancellation or
total failure fails the call and changes no stored included flag.

`ConversationsExhaustive()` is stricter than success: every configured
non-duplicate Reader must be usable and fully listed in that same successful
call, including empty listings. A failed, missing or partial listing prevents
true; an unrelated method hold does not. The answer is false at cycle and
call entry and after restart or rebuild. Later membership withdrawals or
Reader failures do not rewrite that successful call's evidence. This is
Slack's real `ExhaustiveLister` opt-in; its use and retention boundary belong
to the generic [Purge lifecycle](ingester-persistence.md#lifetimes).

A successful union may omit a conversation after ordinary membership loss
or a Reader failure. Normal [deselection](ingester-core.md#selection-and-deselection)
stops reading and lets unrefreshed membership age out; a healthy Reader can
keep shared conversations fresh. No message or membership request probes
outside listed membership. After `cutover_purge.state=done`, ordinary
deselection retains stored history. Before then, removing a configured Reader
can let the pending purge delete conversations only it saw; keeping a revoked
or failing Reader configured instead prevents an exhaustive listing
([Cutover data and purge](../operator/setup.md#cutover-data-and-purge)).

### Reader choice and failover

[Reader choice, D83](ingester-decisions.md#D83) ranks eligible Readers by the
highest 64-bit FNV-1a hash of the subject, one zero byte and the Reader Key,
with ties in configuration order.
The subject is the conversation ID for membership and Fetch, or the looked-up
ID for directory calls. A Fetch step retains one **Fetching Reader** across
its exchanges until ineligible; a lookup never changes that route.

A conversation exchange can replace its Reader after credential failure, a
hold on the requested method, or one of these subject-level codes:
`channel_not_found`, `not_in_channel`, `access_denied`,
`channel_is_limited_access`, `method_not_supported_for_channel_type`,
`ekm_access_denied`, `team_access_not_granted`. These exclude that Reader
from the conversation for the cycle across history, replies and members;
the first two also withdraw its membership evidence. The last two are
credential failures on `auth.test` and `users.conversations` only.
The next eligible Reader in the same ranking takes over, with tried Readers
excluded for that exchange even for a zero-length hold.

Slack paging cursors stay with the receiving token. Member and reply failover
discard partial results and restart at page one with the replacement Reader;
history keeps its timestamp position and bounds. Failed steps return no
partial messages, cursor progress, marks or presence evidence.
`thread_not_found` retains its [empty-thread meaning](ingester-slack-history.md#thread-state-the-mark).

With usable Readers but no eligible conversation Reader, the step returns
`conversation_unavailable`, or `rate_limited` when holds alone prevent it.
A mixture of failed/excluded members and held peers is not holds alone.
Conversation methods never wait for their method holds. Network failures,
HTTP 5xx, undecodable answers and internal-code conversation failures end the
step without peer attempts. Errors retain the [closed classes](ingester.md#14-error-classes);
`ErrorCodeClasses` supplies the base code table.

Authentication recovery, listings and `Posters` lookup work may wait for
holds; conversation calls and Fetch author/mention lookups defer their step
when only holds remain. This is distinct from total Reader failure above and
from ordinary pacing, which always waits.

### Posters and the shared directory

All Readers share one in-memory directory and one per-cycle failed-ID cache
([`posters.go`](../../internal/ingest/slack/slackconn/posters.go)). Lookups
rank the requested ID among all usable Readers, independently of conversation
membership. Only Reader credential failure or a hold on the lookup method
permits lookup failover.

A `B…` ID uses `bots.info`; other user IDs (`U…`, or Enterprise Grid `W…`)
use `users.info`. A user's current name is the first nonblank profile display
name, profile real name, top-level real name or username; `is_bot` gives its
bot flag and `deleted` its gone flag. A bot uses its name, bot flag true and
gone from `deleted`. Message profiles and mention labels never name posters.

The directory retains the last good answer per ID; author and render steps
look up only IDs with no answer. A full poster refresh looks up every requested
known ID again once per `poster_refresh_period` (default 30 minutes), subject
to pacing, and is the only rename path. Restart refills the directory through
a full refresh.

Other answered failures, including subject codes, not-found, undecodable or
mismatched answers and internal codes, are cached once per ID per cycle across
Readers and callers. Earlier answers survive. A failed user lookup reports
nothing; a failed bot lookup can still report its type from `B…`, with no
name and gone unknown.

Network failures, HTTP 5xx, cancellation and exhausted Reader recovery fail
the caller without a failed-ID cache entry. A failed `Posters` call applies no
reports; the runner keeps its observed posters and retries the refresh
(including a full refresh) next cycle. Answers already in the directory survive. Holds follow the
[instance-wait versus step-deferral policy](#reader-choice-and-failover).

### Attribution and the author name

Each message's author is resolved when it is mapped
([`slackconn/mapping.go`](../../internal/ingest/slack/slackconn/mapping.go)):

- **`user` set**: that user, even with `bot_id` set too; `bots.info` is not
  called.
- **Only `bot_id`**: `bots.info`, once per bot while the directory holds it.
  If Slack reports a user for the bot, that user; otherwise the bot ID
  itself (poster `<instance>:B…`, bot flag true), also when the lookup fails.
- **Neither**: the fixed native ID `unattributed`
  (`slackconn.UnattributedAuthor`). Such a message is not skipped, so it is
  stored and counted and never fails its conversation. That poster is never
  looked up or reported; Slack IDs are upper case, so it cannot collide.
  Visibility is decided by membership, so it grants no access.

**The author name at ingest** is the author's current directory name when
the message is emitted, looked up first if needed; for a backfilled message,
the name at backfill time. A failed lookup leaves it absent, never a raw ID.
A lookup with no answer at all fails the conversation's step instead, so the
page is fetched again: a stored author never changes, and a stored rendering
changes only with the raw text, so a guess made during an outage would last.

### Membership

A 1:1 DM needs no `conversations.members` request: its members are the chosen
listing Reader's authenticated identity and that listing's caller-relative
partner. A self-DM has one member. Two Readers sharing a DM derive the same
two parties and store one conversation.

Channels and group DMs page `conversations.members` to completion (up to 200
members per request), reporting each member once in source order. Permitted
[failover](#reader-choice-and-failover) restarts the entire list. An unresolved
page failure or repeated cursor returns the zero report, so a partial list
never clears stored members. The runner records a failed snapshot attempt
with its error class and leaves stored rows unchanged.

### Mentions

Slack writes a user mention as `<@U…>` or `<@U…|label>` (`W…` too), the label
being the name shown when the message was written
([`slackconn/mentions.go`](../../internal/ingest/slack/slackconn/mentions.go)).

- **Mentioned IDs are recorded from the raw text** in `MentionIDs`, so core
  records them on the item whether or not they render.
- **Rendered before storage.** The connector implements `ingest.MessageRenderer`;
  core calls `RenderMessage` only for a new message or changed raw text and
  continues hashing the raw text. The render step replaces each user mention
  with `@<current name>` from the directory, looking up an unknown user
  first, so a first-seen user's name is in the stored text.
- **Only a failed lookup leaves the raw mention**, label included (the label
  is a historical name and never used). A lookup with no answer at all fails
  the conversation's step, as for the author.
- **Everything else is left as is**: channel links, special mentions
  (`<!here>`, `<!subteam^…>`), bot mentions (`<@B…>`). A message with no user
  mention renders to nothing, and core stores its raw text.
- **A rename is never an edit**, and causes no re-render or lookup; the
  stored text keeps the name at rendering time.
- **Re-rendered only when the raw text changes**, which the trailing rescan
  detects while the message is inside `rescan_window`
  ([ingester-slack-history.md, The trailing rescan](ingester-slack-history.md#the-trailing-rescan));
  the older band can rarely re-deliver a reply edited since. A mention left
  raw in a message never edited stays raw.

### The base-URL override

`RECALL_CONNECTOR_BASE_URL` (`config.ConnectorBaseURLEnvVar`) points every
web-API connector of a serve at another base URL. It is a test seam and the
only way a served instance reaches a fake source.

- **Loopback only**: an `http` URL whose host is a loopback IP literal
  (`127.0.0.0/8` or `::1`; `localhost` is refused because it resolves through
  host configuration), with no user information, query or fragment. Any
  other value makes serve refuse to start, in every mode, with a fixed
  message naming the variable, never the value. Unset or empty means
  production.
- **Read once, by serve**, at start before the store opens; no connector or
  runner package reads it.
- **Never in production**: the supervisor's serve allowlist omits it, and
  testkit strips it from inherited test environments, setting it only when a
  test hands serve a fake.

A set variable can only reach a process on the same host, and production
paths cannot carry it, so the seam cannot redirect a deployed token.
