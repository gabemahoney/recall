# Ingester: the Slack connector

Part of the ingester architecture ([ingester.md](ingester.md)). This file covers the Slack
connector's configuration, access, client, conversations, posters,
membership and mentions; how it reads history, threads, edits and deletes is
in [ingester-slack-history.md](ingester-slack-history.md). Operator settings
are in [slack-connector.md](../operator/slack-connector.md).

---

## 1k. The Slack connector

A `kind: slack` instance reads one Slack workspace through the Web API with a
user token. The connector is
[`internal/ingest/slack/slackconn`](../../internal/ingest/slack/slackconn/doc.go),
built by serve in [`internal/serve`](../../internal/serve/connectors.go), a
connector like any other. It uses its parent package's helpers
([`internal/ingest/slack`](../../internal/ingest/slack/mapping.go)): the skip
predicate (`slack.IsSkippedMessage`), the external ID (`slack.ExternalID`)
and ts parsing (`slack.ParseTS`). It reads no environment variable; its one
credential is the user token in the secrets file.

It lists the allowlisted channels and the token owner's 1:1 DMs with
qualifying bots, reads their history and threads, re-reads their newest
stretch for edits and deletes, reports posters from `users.info` and
`bots.info`, reads membership from `conversations.members`, and renders user
mentions through the render step.

### Configuration

The `slack` kind's keys (`channels`, `token_key`, `thread_horizon`,
`thread_reread_window`, `rescan_window`, `rescan_period`, `dm_include`,
`dm_bots_add`, `dm_bots_only`) follow the loader and error rules of
[ingester-serve.md §1h](ingester-serve.md#1h-connector-configuration); their problem kinds are
in [connectors.md](../operator/connectors.md).
Invariants:

- **One native-ID rule.** Each `channels`, `dm_bots_add` and `dm_bots_only`
  entry passes `ident.ValidateComposableNative` (no `:`, so `channelID:ts`
  stays unambiguous). Each list is a set in first-seen order. An empty or
  absent allowlist reads no channel; `dm_bots_add` DMs can still be read.
- **An absent DM list is not an empty one.** Absent `dm_bots_only` restricts
  nothing; `[]` admits no bot; a key with no value (null) is refused as
  `empty_value`. `dm_include` is a boolean, default true.
- **`token_key` names a key, never a token.** Required, a valid secrets-file
  key name, and never the admin key (`admin_secret`), so a connector can
  never be handed the admin secret. These checks live in this loader because
  the secrets file's parser ignores keys it does not use.
- **`thread_reread_window` never exceeds `thread_horizon`.** Both are
  positive; the window defaults to the effective horizon.
- **The rescan keys stand alone.** `rescan_window` (default 7 days) and
  `rescan_period` (default 15 minutes) are positive and bounded by no other
  key. Serve always passes both, so every served instance runs the rescan.

The DM keys and rescan keys in a `jsonl` entry are `unknown_key`.

### The connector app

The connector reads through its own recall-owned internal Slack app,
[`slack-connector-app-manifest.yml`](../../slack-connector-app-manifest.yml):

- **Exactly the pinned read-only user scopes** (listed in
  [setup.md §3](../operator/setup.md#3-the-slack-connector)); no
  `mpim` scope and no write scope.
- **No bot user or bot scope**, so every call uses the user token and the
  connector sees what the installing user sees.
- **No event subscriptions, Socket Mode, distribution or app-level token.**
- **Pinned by** [`connector_manifest_test.go`](../../internal/ingest/slack/connector_manifest_test.go),
  whose header justifies each scope.

### Access: the token and its owner

- **The token comes from the secrets file**, under the key `token_key` names.
  Serve hands the connector a provider that re-reads the file, with every
  load check, at each authentication, so a fixed or rotated token is used
  without a restart.
- **Checked before any request**: the `xoxp-` prefix followed by visible
  ASCII only (shape, not validity). A missing file or key, a failed load
  check or another shape fails as `auth` before anything is sent.
- **Errors name the key, never the value.** The token appears in no error,
  log, health or status text; its one use is the `Authorization` header.
  Requests are `POST`s that never follow a redirect, so the header cannot
  reach another host.
- **The owner comes from `auth.test`**, the first request of the first cycle
  after a start, kept in memory; no user ID is configured or hard-coded.
- **A refused token heals itself.** A refusal at `auth.test` or later fails
  as `auth` and the runner retries at most every 5 minutes
  ([ingester-core.md, Authentication failures](ingester-core.md#authentication-failures)).
  `Reauthenticate` reads the token afresh, checks its shape and calls
  `auth.test`, so a fixed token is picked up at the next retry and the cycle
  resumes from the stored cursors.

### Web API polling only

No Socket Mode and no Events API. The core is pull-driven, so each cycle asks
for what it needs and durable cursors give catch-up with no second path;
polling needs only outbound HTTPS and the user token, no app-level token,
event subscription or reachable endpoint.

### One client, counted and paced

Every Slack request goes through one client, which makes request accounting
exact by construction.

- **A fixed method set**: only the tier table's methods; any other is refused
  before sending.
- **The tier table is the one source of rates.** Each method's tier and floor
  (requests per minute) are written once in code (`slackconn.Tiers`), with
  the date last re-checked (`slackconn.TiersVerified`); the operator's copy
  is in [slack-connector.md, Rate limits](../operator/slack-connector.md#rate-limits).
- **Every request counts**, per method at the transport, whatever the answer
  (success, Slack error, 429, 5xx, network failure), retries and `auth.test`
  included. Counts carry the configured token-key name as their Credential,
  never the token value or a conversation, and are kept by UTC minute and
  handed to the runner (`ingest.RequestCounter`). Status shows them to admin
  only.
- **The enforced cap** is half the tier floor, derived from that table by
  `Tier.Cap()`, per method on each client in every rolling window
  `[t, t+1m)` on the injected client clock. Every sent attempt uses room,
  including backfill, poster refreshes, rescans, authentication and retries.
  A burst waits for room, so a cycle may stretch; cycles never overlap.
  UTC-minute counts and hourly totals are observations, not the cap's
  definition or proof
  ([slack-connector.md, The request budget](../operator/slack-connector.md#the-request-budget)).
- **The creation deadline** blocks every request, including `auth.test`,
  until one `RateWindow` (one minute) after client construction on that
  clock. It covers serve start and recovered-panic connector rebuilds.
  Elapsed time before the first call counts; ordinary reauthentication
  does not restart the wait. There is no bypass setting.
- **Authentication also shares one window** across all Slack clients and
  instances in the serve process, at the same tier-derived `auth.test` cap.
  Every sent `auth.test` counts, including startup, retries, reauthentication
  and unsuccessful attempts, regardless of token or returned identity. The
  identity is unknown until the response, so the window keeps send times,
  not a token or identity registry. The
  [scheduler owns its lifetime](ingester-serve.md#what-serve-runs).
- **Both auth windows admit together.** A send needs room in the client
  and shared windows, with the creation deadline and client's method hold
  satisfied, and counts once in each. Waiting resets no history or hold and
  consumes no capacity in either window; cancellation while waiting sends
  nothing. Only `auth.test` uses the shared window: an instance waiting to
  authenticate leaves eligible non-auth requests in an already-authenticated
  peer free to continue under their own pacing.
- **`Retry-After` is honoured per method on each client.** An HTTP 429 holds
  that client's method only, for its `Retry-After` (a minute when missing or
  unusable), then the call is retried, never skipped, still subject to the
  applicable caps and retained request history. Waiting for either cap alone
  is not a 429. Each 429 is reported to the runner
  (`ingest.RateLimitObserver`) before the wait, so status shows the limit
  while it lasts, and the cycle still succeeds when the retry does.

#### Cycle timing

`cycle_interval` schedules starts, not a maximum cycle duration. After an
overrun the next cycle starts at once. Cap waits or a large whole-thread
`Fetch` can delay the next membership refresh, polling and rescans: the
backfill budget is checked only between Fetch calls, and one thread's reply
pages finish without yielding. Nominal latency figures assume cycles fit
the interval. Passing the interval/max-age configuration rule alone does
not guarantee fresh membership; actual snapshot age controls
[visibility](read-path-visibility.md#the-visible-set), so a stretched cycle
can leave conversation data [admin-only](read-path-visibility.md#admin-only).

### Errors map to the closed classes

Every failure takes one of the six classes, with a detail naming the method
and Slack's error code, never source data: a refused token (missing,
invalid, revoked, expired, wrong type, missing scope, account or workspace
refusing) is `auth`; a conversation or thread not found, joined or
accessible is `conversation_unavailable`; Slack's `ratelimited` code is
`rate_limited`; a network failure, 5xx or Slack's own failure is
`source_unavailable`; an undecodable answer is `malformed_source`; any other
code is `internal`. The full list is `slackconn.ErrorCodeClasses`.

### Which conversations

- **Exactly the allowlist.** The connector discovers no channel; DMs enter
  only through the DM rule.
- **Descriptors come from `conversations.info`**, every cycle, in allowlist
  order. The kind is read only from Slack's kind flags, never the ID prefix
  (a private channel may carry a `G` ID, a group DM a `C` ID).
- **A DM-kind ID is never read through the allowlist**; an allowlisted ID
  that is the owner's 1:1 DM with a qualifying bot is still included, as a
  DM.
- **An unavailable conversation keeps its place.** One listed earlier in the
  process stays listed with its last descriptor, so its reads fail and its
  membership ages out rather than vanishing.
- **Either is a condition, not a failure.** The first such ID is the cycle's
  condition: health shows `conversation_unavailable` with a fixed detail that
  names no ID, the others are read and the cycle succeeds.
- **Any other listing failure is instance-wide**, failing the cycle.
- **An `auth` code about one conversation** (such as `ekm_access_denied` or
  `team_access_not_granted`) stops the whole instance like any `auth`
  failure; removing that channel from the allowlist clears it.

### Which DMs are included

With `dm_include` on, the connector also includes the token owner's 1:1 DMs
with qualifying bots
([`slackconn/dms.go`](../../internal/ingest/slack/slackconn/dms.go)). It
implements `ingest.ConversationSelector`, so each cycle it holds the
selection view, and lists the selected DMs after the channels. Keys and use:
[slack-connector.md, DMs with bots](../operator/slack-connector.md#dms-with-bots).

- **Discovery is one listing per cycle**: `users.conversations` with
  `types=im`, paged to the end through the client. Group DMs are never asked
  for. A failed page or repeated paging cursor fails the cycle.
- **The rule.** A DM with partner P is included only when P meets, in order:
  1. **membership**: P is a fresh current member of an allowlisted channel in
     the selection view, or on `dm_bots_add`. Only allowlisted channels
     count, so an included DM cannot keep itself included;
  2. **`dm_bots_only`**: unset, or P is on it;
  3. **bot flag**: P's bot flag is true (unknown is not a bot).
- **The bot flag comes from recall first**: the stored flag when known, else
  `users.info`, asked only about a partner past condition 1, once after each
  full poster refresh, with `is_bot` read tri-state. A lookup that fails
  about the partner keeps the last known flag (the poster directory's last
  good answer, else selection's own, else unknown); a lookup that gets no
  answer at all fails the listing, so no flag changes that cycle.
- **Why restricted**: condition 1 is judged from recall's own data before
  anything is asked, so a human the owner DMs, in no allowlisted channel and
  on no list, is never looked up and leaves no trace. Selection's lookups use
  the poster directory but never create a poster.
- **Never included, and no record**: the self-DM, group DMs, bot-to-bot DMs
  (the owner is not a party), DMs with humans and every other unselected DM
  get no conversation, membership or poster record, and nothing is read.
- **An included DM follows the channel path**: kind `dm`, no name,
  membership exactly its two parties reported complete without a request,
  and history, threads, skips, fetched count, mentions and external IDs as
  for a channel.
- **The rule is applied every cycle.** A DM whose partner stops qualifying is
  deselected generically
  ([ingester-core.md, Selection and deselection](ingester-core.md#selection-and-deselection)).
  `dm_include: false` lists no DM and makes no DM request.
- **The DM-list warning**: partners past condition 1 with a true bot flag
  that fail condition 2 (with an empty `dm_bots_only`, every such bot;
  `dm_bots_add` bots not on it included). Nothing counts when `dm_bots_only`
  is unset or `dm_include` is false, nor any non-bot, unknown-flag or
  unqualified partner. Reported through `ingest.ListExclusionReporter` and
  persisted after a successful listing
  ([ingester-persistence.md §1c](ingester-persistence.md#the-list-warning-014)).

**Timing.** The view is built before the cycle's membership refresh, so on a
fresh state a DM qualifying through channel membership is first included, and
first counted in the warning, in the second cycle. After serve was down
longer than `membership_max_age`, such DMs are deselected for one cycle; this
is accepted, since nothing is deleted and their own membership is stale
anyway. After a restart, a `dm_bots_add` bot with no fresh channel
membership whose lookup fails has an unknown flag until a lookup answers. A
left-out bot that leaves every allowlisted channel stops counting two cycles
later.

### Posters and the directory

Poster reports come from `users.info` and `bots.info`
([`slackconn/posters.go`](../../internal/ingest/slack/slackconn/posters.go)).
A `B…` native ID is a bot looked up with `bots.info`; any other (`U…`, or
`W…` for Enterprise Grid) is a user looked up with `users.info`.

- **A user's name**: the profile display name, then profile real name, then
  top-level real name, then username, skipping blank values; none means
  unknown. `is_bot` gives the bot flag, `deleted` gives gone.
- **A bot** is reported with its name, bot flag true, gone from `deleted`.
- **Only these answers name a poster**, never a name embedded in a message
  (`user_profile`, a mention label), which is the name at posting time.

**The directory** keeps in memory what these methods last answered per ID.
The author and render steps read it and look up only an ID with no answer.
Nothing is persisted; the full refresh after a restart refills it.

**Refreshes and their cost.** No method in scope lists a workspace's
posters, so a full refresh reports the posters `recall` knows. A **full
refresh**, once per `poster_refresh_period` (30 minutes by default), looks
every requested ID up again, subject to the
[cap](#one-client-counted-and-paced); it is the only path by which a rename
arrives. An **observed refresh** answers from the directory, so at steady
state a lookup is made only for an ID new to it.

**Failed lookups.** Two kinds:

- **The source says nothing about this ID** (`user_not_found`,
  `bot_not_found`, an undecodable answer, or one naming another ID). A user
  is omitted from the reports, never given a made-up name or flag. A `B…` ID
  is still reported with the bot flag true, no name and gone unknown, since
  `B` is Slack's own type tag. Any earlier directory answer stays. It is not
  looked up again that cycle.
- **No answer at all** (`auth`, `source_unavailable`, Slack's `ratelimited`
  code, cancellation). The whole `Posters` call fails at the first such
  lookup without trying the rest; the runner applies nothing and runs the
  refresh again next cycle. Answers already received stay in the directory.

An HTTP 429 is not a failed lookup: the client waits and retries.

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

### Membership from conversations.members

Each included channel's membership is read every cycle
([`slackconn/membership.go`](../../internal/ingest/slack/slackconn/membership.go)):

- **Paged to the end, reported complete**: 200 members a page, following the
  paging cursor (never stored) until empty, each member once in Slack's
  order.
- **A failure on any page reports nothing**: a failed page or repeating
  cursor (`malformed_source`) returns the zero report with the error, so a
  partial list is never reported.
- **Cost**: one request per 200 members per included channel per cycle; an
  included DM costs none.

### Mentions

Slack writes a user mention as `<@U…>` or `<@U…|label>` (`W…` too), the label
being the name shown when the message was written
([`slackconn/mentions.go`](../../internal/ingest/slack/slackconn/mentions.go)).

- **Mentioned IDs are recorded from the raw text** in `MentionIDs`, so core
  records them on the item whether or not they render.
- **Rendered before storage.** The render step replaces each user mention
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
