# Slack connector settings

How a `kind: slack` instance reads its Readers' conversations, follows
threads and edits, and stays within the request budget. Install each
Reader's [app scopes](setup.md#reader-scopes) and store its bot token as in
[Step 2](setup.md#step-2-install-the-app-and-store-the-token). Configuration
keys are in [Instances](connectors.md#instances); technical choice and
failover rules are in the
[Slack ingester architecture](../architecture/ingester-slack.md).

## Reader membership

An instance reads every public or private channel, 1:1 DM (with a human,
bot or the Reader itself), and group DM that a usable Reader belongs to,
including archived conversations. There is no conversation list to
configure. Each Reader's fully paged `users.conversations` result is its
Reader Listing. Shared conversations are fetched and stored once.
No history, replies or member-list request is sent for a conversation
outside every complete current-cycle Reader Listing; incomplete listings
contribute nothing.

Ordinary removal of a Reader, leaving a conversation, or deselection stops
further reading when no remaining usable Reader lists it. Stored history
stays. Membership that is no longer refreshed eventually exceeds
[`membership_max_age`](visibility.md#membership_max_age-and-the-cross-file-rule),
so those items become admin-only. Healing or rejoining resumes from the
stored cursors. A DM between two Readers can remain visible through a
healthy Reader when the other fails or is removed.
Changes to `readers` follow the [restart rule](connectors.md#the-restart-rule).

Reading a conversation does not grant every caller access to it. Admin
access, declared-bot access and the privacy limits of poster records are
explained in [What a declared bot sees](visibility.md#what-a-declared-bot-sees).

<a id="dms-with-bots"></a>

### DM-list warning

**The DM-list warning.** When `dm_bots_only` leaves out bots whose DM would
otherwise be read, status shows a DM-list warning on the instance. Every
caller sees the number of bots left out (`DM_LIST_WARNING_BOTS` in the
table, `dm_list_warning.bot_count` in JSON); only admin sees which bots
(`DM_LIST_EXCLUDED_POSTER`, `dm_list_warning.poster_ids`). The warning does
not change the instance's state; it updates after each cycle whose DM
listing succeeds, and a bot not on `dm_bots_add` that leaves every
allowlisted channel stops counting two cycles later. Either add the bot to `dm_bots_only` and
restart serve, or accept the exclusion and leave the warning. A bot in no
allowlisted channel and on neither list, such as an integration bot the
owner talks to directly, is left out with no warning: add it to
`dm_bots_add` to read its DM. The fields are in
[Connector deployment status](../reference/status.md#connector-deployment-status),
and reading the warning in
[Connector health and backfilling](availability.md#connector-health-and-backfilling).

## Thread replies: the horizon and D

The backfill reads each conversation's full history and every thread's
replies, whatever its age. After that, each cycle re-reads the
newest D of each conversation (`thread_reread_window`) and fetches the new
replies of every thread there. `thread_horizon` defaults to 30 days and D to
the horizon. With D shorter than the horizon, the rest of the horizon is
re-read once per `rescan_period` ([How D is set](#how-d-is-set)). Replies to
threads older than the horizon are
[not tracked](../reference/connector-deployments.md#replies-to-old-threads-are-not-tracked).
Status shows both windows for every instance, in the `THREAD_HORIZON` and
`REREAD_WINDOW` columns (`thread_horizon` and `thread_reread_window` in
JSON), as Go durations: `720h0m0s` is 30 days.

## Freshness: the trailing rescan

The per-cycle reads pick up new messages and new replies; the trailing
rescan picks up edits and deletes. Once per `rescan_period` (default `15m`),
each included conversation, channels and DMs alike, has its last
`rescan_window` (default `168h`, 7 days) of messages and thread replies read
again: an edit replaces the searchable text, and a message deleted in Slack
is deleted from recall. A conversation is rescanned only once its backfill
is complete.

- **Expected timing.** When cycles fit `cycle_interval`, an edit or delete
  inside the window normally shows within the rescan period plus one
  interval: about 17 minutes at the defaults (`15m` plus `2m`). See
  [cycle timing](../architecture/ingester-slack.md#cycle-timing) for delays.
  A shorter `rescan_period` or `cycle_interval` reduces this nominal latency
  and costs more requests per hour; a longer
  `rescan_window` reaches older edits and deletes and costs more requests
  per rescan.
- **The cost.** Each rescan reads `conversations.history` over the window
  and `conversations.replies` for the threads with replies in it. Its
  requests count toward the [request budget](#the-request-budget).
- **The gaps.** Edits and deletes of messages older than the window are
  [never picked up](../reference/connector-deployments.md#edits-and-deletes-older-than-the-rescan-window),
  and replies under a parent older than the horizon are not rescanned.
- **Status.** Every caller sees both settings for each instance, in the
  `RESCAN_WINDOW` and `RESCAN_PERIOD` columns (`rescan_window` and
  `rescan_period` in JSON), as Go durations: `168h0m0s` and `15m0s` at the
  defaults.

Set either key in [`connectors.yaml`](connectors.md#instances) and restart
serve. `recall status` reads `connectors.yaml` itself, so it shows a new
value even before serve restarts. Serve runs with the new value once
`recall supervise restart serve` printed
`serve restarted: pid <old> -> pid <new>` and the supervisor block shows
serve `running`; `recall_status` over MCP shows serve's own values.

## How D is set

D (`thread_reread_window`) defaults to the full horizon, so each cycle
re-reads every thread inside the horizon. Leave it there unless the request
counts show that the per-cycle re-read does not fit the budget.

1. **Read the counts after backfill.** Once every included conversation's
   backfill is complete, select the instance and each Reader Key in the
   [admin request table](#reading-the-request-counts), then compare its
   per-method counts with the [request budget](#the-request-budget)
   ([The budget measurement](#the-budget-measurement)). The per-cycle
   re-read shows in `conversations.history` and `conversations.replies`.
2. **Lower D only if it does not fit.** Set `thread_reread_window` to the
   largest value that fits, preferably at least `168h` (7 days), and never
   above `thread_horizon`: a longer D is refused
   (`reread_window_over_horizon`). For instance `work`:

   ```yaml
   instances:
     - name: work
       kind: slack
       readers:
         - slack_work_reader_a
         - slack_work_reader_b
       thread_reread_window: 168h
   ```

   Coverage does not change: the part of the horizon older than D is
   re-read once per `rescan_period`. When
   [cycles fit their interval](../architecture/ingester-slack.md#cycle-timing),
   a reply to a thread older than D but inside the horizon normally lands
   within the rescan period plus one interval, about 17 minutes at the
   defaults, instead of within an interval
   ([Replies to threads older than D](../reference/connector-deployments.md#replies-to-threads-older-than-d)).
3. **Restart serve.** The new D applies only after
   `recall supervise restart serve`.
4. **Confirm it in status.** `recall status --state-dir <serve.state_dir>`
   shows the new D in the `REREAD_WINDOW` column (`thread_reread_window` in
   JSON), even before serve restarts; serve runs with it once step 3 printed
   `serve restarted: pid <old> -> pid <new>`.
5. **Read the counts again.** Wait about an hour after the restart before
   reading the same instance and Readers' counts, so they hold only
   requests made with the new D.

## Rate limits

Each Reader's bot app shares its per-workspace, per-method Slack limit
with the bot's own traffic. recall enforces at most half the tier floor
per Reader and method in every rolling one-minute window, including
backfill and bursts. These are the connector's implemented tiers, last
verified on 2026-10-07:

| Method | Slack tier | Floor (requests/minute) | Enforced cap per Reader (rolling minute) | 60-minute comparison (derived) |
|--------|------------|-------------------------|-----------------------------------------|-------------------------------|
| `auth.test` | Special | 100 | 50 | 3000 |
| `bots.info` | Tier 3 | 50 | 25 | 1500 |
| `conversations.history` | Tier 3 | 50 | 25 | 1500 |
| `conversations.members` | Tier 4 | 100 | 50 | 3000 |
| `conversations.replies` | Tier 3 | 50 | 25 | 1500 |
| `users.conversations` | Tier 3 | 50 | 25 | 1500 |
| `users.info` | Tier 4 | 100 | 50 | 3000 |

The history/replies tiers assume internal customer-built apps, exempt from
the May-2025 cut for commercially distributed non-Marketplace apps. For
`auth.test`, Slack states "hundreds of requests per minute"; recall uses a
floor of 100. The hourly comparisons are 60 times the enforced minute cap.

Every sent attempt is charged to the Reader that sends it, including
instance-wide discovery and lookups, retries, Slack errors, HTTP 429s,
server errors and network failures. All Readers across all instances and
connector rebuilds in one serve process also share a 50-request rolling
minute admission window for `auth.test`. Waiting for local or shared cap
room sends and counts nothing; it can stretch cycles without overlapping
them. These pacing waits do not trigger Reader failover.

**The first request waits until one minute after client creation**, at
serve start and after a recovered-panic rebuild, including `auth.test`.
Elapsed time before the first call counts; ordinary reauthentication does
not restart this wait. Promoting a duplicate or changing a Reader Identity
adds a further full minute before its next request, preserving earlier
request history. There is no bypass setting.

A Slack HTTP 429 or decoded `ratelimited` answer holds that Reader and
method for `Retry-After` (one minute if missing or unusable). Holds survive
cycle boundaries. Another eligible Reader can serve the call. If only
holds block a conversation call or its author/mention lookup, the step
returns immediately and resumes in a later cycle. When holds are the only
obstacle, authentication waits when no Reader is usable, listings wait when
none can complete, and poster refresh lookups wait when all candidates for
the method are held. See
[Reader choice and failover](../architecture/ingester-slack.md) for paging
restarts and replacement order, and [Reader states](availability.md#reader-states)
for status and remedies.

## The request budget

Budget each Reader separately against the [caps](#rate-limits). Choice is
deterministic, with no promise of equal or round-robin sharing. A
conversation's history, replies and membership requests are charged only
to the Reader that actually sends them, including abandoned attempts and
replacement requests.

| Work | Requests before retries/failover |
|------|--------------------------------|
| Discovery each cycle | A full paged `users.conversations` listing per usable, nonduplicate Reader: at least one request each, following every page. It is not one listing for the instance. |
| Each selected conversation per cycle | `conversations.history` over the newest D (or farther back to catch up after downtime), at most 200 top-level messages per page and at least one request. `conversations.replies` fetches new replies for threads there, following every page. |
| Membership each cycle | A full `conversations.members` listing for each selected channel or group DM, requested 200 members per page: at least one request, potentially more than `ceil(members/200)` if Slack returns short pages. A 1:1 DM uses listing metadata and makes no membership request. |
| Each conversation per `rescan_period` | History and replies over the trailing rescan window; with D shorter than the horizon, the older band also costs history and replies requests. |
| Poster directory | `users.info` or `bots.info` for IDs not yet resolved; the full refresh repeats lookups for known posters every `poster_refresh_period` (default `30m`). Readers share one directory. |
| Authentication | One `auth.test` per Reader at startup and per authentication attempt; accepted tokens are reused. |

For each Reader and method, multiply its per-cycle requests by cycles per
hour (30 at the default `2m` interval) and its per-period requests by periods
per hour (4 at the default `15m` rescan period; 2 at the `30m` poster refresh).
For example, one-page listings cost **30 `users.conversations` requests per
hour per listed Reader**. A conversation needing one history and one
membership page every cycle adds 30 requests/hour of each method to the
chosen Reader if it sends every call; a 1:1 DM adds no members calls.
Replies, rescans, new posters, retries and failover add their actual costs.
These are default-timing estimates, not measurements; longer cycles change
the number of cycles per hour.

Many posters can stretch a refresh while requests wait for room. Increasing
[`poster_refresh_period`](connectors.md#cycle-settings) lowers that hourly
cost but delays renames. Full refreshes update known poster names; the
connector never changes D, the horizon or its budget automatically.

## Reading the request counts

Only admin sees the counts. Run the
[admin status check](health-checks.md#admin-status-check) as admin
([Admin through the CLI](secrets.md#admin-through-the-cli)). Select the
connector by `name`, then each Reader by its Credential `key`: counts are
at `connectors[].credentials[].request_counts`. The key is an entry in
`readers`, such as `slack_work_reader_a`, never a token value. Without
`--json`, select the same `CONNECTOR` and `KEY` in the
`CONNECTOR KEY METHOD REQUESTS_LAST_60_MINUTES BUSIEST_MINUTE` table after
the Reader table. Keep Readers' figures separate; do not divide an
instance total by its number of Readers. Field definitions, the UTC-minute
window and cycle-flush lag are in
[Connector deployment status](../reference/status.md#connector-deployment-status).

## Rate limited and `auth`

Use the canonical [Reader states](availability.md#reader-states) table to
interpret `rate_limited`, credential failures, duplicates and all-Reader
failures, and to find the remedy for each. Pacing and hold behavior are in
[Rate limits](#rate-limits).

## The budget measurement

**Operator-only** ([operator-only steps](setup.md#operator-only-steps)).
Once every selected conversation's backfill is `complete` in the
[admin status check](health-checks.md#admin-status-check), let the instance
run for at least 60 minutes, then select each Reader Key in the
[admin request counts](#reading-the-request-counts). For each Reader and
method, compare `last_60_minutes` with the derived 60-minute comparison
and `busiest_minute` with its enforced half-floor cap
([Rate limits](#rate-limits)). A 60-minute window that contains a full poster
refresh is part of steady state. Record the counts and the comparison per
instance, Reader Key and method in the rollout notes, never in the repo.
Keep different Readers' counts separate; account for each bot's own app
traffic too. UTC-minute counts cannot prove a rolling-minute cap; they
neither align with every rolling window nor include the bot's other traffic.
When the per-cycle thread re-read does not fit, lower D
([How D is set](#how-d-is-set)).
