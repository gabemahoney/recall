# Slack connector settings

How a `kind: slack` instance chooses DMs, follows threads and edits, and
stays within Slack's rate limits. Creating the app, storing its token and
declaring the instance are in the setup guide's
[Slack connector](setup.md#3-the-slack-connector) section; the keys are in
[Instances](connectors.md#instances); the engineer-facing rules are in the
[ingester architecture](../architecture/ingester.md#1k-the-slack-connector).

## DMs with bots

With `dm_include` on (the default), the instance also reads the token
owner's 1:1 DMs with bots. A DM is read only when its other party:

1. is a current member of an allowlisted channel, or is on `dm_bots_add`;
2. is on `dm_bots_only`, when that key is present; and
3. is reported by Slack as a bot. A user whose bot flag is unknown is not a
   bot.

So the bots whose DMs are read are (the bots in an allowlisted channel plus
`dm_bots_add`) limited to `dm_bots_only` when it is present. Nothing else is
ever read: not group DMs, not DMs between bots (the token owner is not in
them), not the owner's DMs with humans or with themselves, and not a DM with
a bot that fails a condition. Those DMs leave no record in recall: no
conversation, no membership and no poster. DM selection never looks up in
Slack a human the owner DMs who is in no allowlisted channel and on no list;
that human leaves no poster record unless they are a member, author or
mention in an included conversation.

A DM's members are exactly the token owner and the bot, so under
[`visibility.yaml`](visibility.md) the bot sees its own DM, the token owner
sees it when listed in `human_callers`, and admin sees it. A grant naming
the DM's conversation reference would widen that like any grant, so grant no
DM.

The lists take Slack user IDs, the part after `work:` in a poster ID
([Find the bot's poster ID](visibility.md#step-1-find-the-bots-poster-id)).
To read the DM with a bot that is in no allowlisted channel (`U0EXAMPLE01`),
and to read no DM other than that bot's and that of `U0EXAMPLE02`, a bot in
`C0EXAMPLE01`:

```yaml
instances:
  - name: work
    kind: slack
    channels:
      - C0EXAMPLE01
    token_key: slack_work_token
    dm_include: true
    dm_bots_add:
      - U0EXAMPLE01
    dm_bots_only:
      - U0EXAMPLE01
      - U0EXAMPLE02
```

- **Absent, `[]` and no value differ.** Absent `dm_bots_only` sets no limit;
  `dm_bots_only: []` admits no bot, so no DM is read; a key written with no
  value (`dm_bots_only:`) is refused (`empty_value`), because it could mean
  either. `dm_bots_add: []` adds no bot, like leaving it out.
- **A repeated ID counts once.** An entry that is not a valid user ID is
  refused (`malformed_user_id`); see
  [Invalid or missing file](connectors.md#invalid-or-missing-file).
- **`dm_include: false` reads no DM.** Lists given with it are valid and
  have no effect.
- **Edits need a restart.** Serve reads `connectors.yaml` only at start
  ([The restart rule](connectors.md#the-restart-rule)).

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

**A DM that stops qualifying keeps its history but loses its reader.** The
rule is applied every cycle. When a DM stops qualifying (Slack reports the
other party as not a bot, the bot leaves every allowlisted channel, its last
allowlisted channel is removed from `channels`, or the bot is dropped from a
list), the DM is no longer read and nothing is deleted. Its membership is no
longer refreshed, so once it is older than
[`membership_max_age`](visibility.md#membership_max_age-and-the-cross-file-rule)
the DM's items become admin-only: the bot loses access to its own DM history
until the DM qualifies again. Before you narrow a list, remove a bot from a
channel or remove a channel from `channels`, decide whether each bot that
stops qualifying still needs its DM history.

**Timing.** A DM that qualifies through channel membership is first read in
the instance's second cycle, because the rule reads the channel membership
recorded by earlier cycles. After serve has been down longer than
`membership_max_age`, such DMs are left out for one cycle and read again on
the next; nothing is deleted.

## Thread replies: the horizon and D

The backfill reads each channel's full history and fetches every thread's
replies, whatever the thread's age. After that, each cycle re-reads the
newest D of each channel (`thread_reread_window`) and fetches the new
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
   backfill is complete, select the instance and Credential key in the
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
       channels:
         - C0EXAMPLE01
       token_key: slack_work_token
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
   `serve restarted: pid <old> -> pid <new>`:

   ```
   CONNECTOR  STATE  LINE  LAST_SUCCESSFUL_CYCLE  THREAD_HORIZON  REREAD_WINDOW  RESCAN_WINDOW  RESCAN_PERIOD  RATE_LIMITED
   work       ok     -     2026-10-05T11:59:30Z   720h0m0s        168h0m0s       168h0m0s       15m0s          false
   ```

5. **Read the counts again.** Wait about an hour after the restart before
   reading the same instance and Credential's counts, so they hold only
   requests made with the new D.

recall never changes D, the horizon or the budget on its own. Record the
counts that led to a D by instance, Credential key and method in the rollout
notes, never in the repo.

## Rate limits

Slack's rate limits apply per method, per workspace, per app. The connector
relies on these tiers, re-verified on 2026-10-07 against Slack's rate-limits
page, the May-2025 rate-limit change for apps not approved for the Slack
Marketplace, and each method's reference page:

| Method | Slack tier | Floor (requests per minute) | Enforced cap (requests per rolling minute) | 60-minute comparison (derived) |
|--------|-----------|-----------------------------|-------------------------------------------|-------------------------------|
| `auth.test` | Special | 100 | 50 | 3000 |
| `bots.info` | Tier 3 | 50 | 25 | 1500 |
| `conversations.history` | Tier 3 | 50 | 25 | 1500 |
| `conversations.info` | Tier 3 | 50 | 25 | 1500 |
| `conversations.members` | Tier 4 | 100 | 50 | 3000 |
| `conversations.replies` | Tier 3 | 50 | 25 | 1500 |
| `users.conversations` | Tier 3 | 50 | 25 | 1500 |
| `users.info` | Tier 4 | 100 | 50 | 3000 |

The connector app is an internal app, so it is exempt from the May-2025 cut,
which limits `conversations.history` and `conversations.replies` to one
request per minute only for commercially distributed apps not approved for
the Marketplace. Slack states `auth.test` as "hundreds of requests per
minute"; recall uses the Tier 4 floor for it.

recall enforces half the floor per method on each client in every rolling
one-minute window. Backfill, full poster refreshes, rescans, authentication
attempts and retries all use this cap. Every sent attempt consumes room,
including Slack errors, HTTP 429s, server errors and network failures. A
request waits for room, so bursts can stretch a cycle; cycles never overlap.
The hourly figures are derived comparisons: 60 times the minute cap.
Status's UTC-minute counts and hourly totals are observations; they neither
define nor prove the rolling cap.

Authentication attempts also share the existing `auth.test` cap across all
Slack instances in one serve process, regardless of token. An instance can
wait to authenticate while an already-authenticated peer keeps ingesting
through eligible non-auth requests. The
[Slack client design](../architecture/ingester-slack.md#one-client-counted-and-paced)
describes how the client and shared windows work together.

**The first request waits until one minute after client creation.** This
includes `auth.test`, at serve start and after a recovered-panic connector
rebuild. Time elapsed before the first call counts toward that minute;
ordinary reauthentication does not restart it. There is no bypass setting.

## The request budget

The [cap](#rate-limits) applies during backfill and refreshes as well as
steady state. The full poster refresh runs every `poster_refresh_period`
(default `30m`) and costs one `users.info` per known user poster and one
`bots.info` per known bot-ID poster. Many known posters can stretch the
cycle while these calls wait for room. Raising `poster_refresh_period`
reduces their hourly cost ([Cycle settings](connectors.md#cycle-settings))
but delays renames: the full refresh is the only way a poster's new name
reaches recall.

What a steady-state cycle costs, per included channel: one
`conversations.info`; one `conversations.history` per 200 top-level messages
in the newest D (at least one); `conversations.members` once per 200 members
(`ceil(members/200)` requests); and `conversations.replies` only for threads
with new replies. `users.info` and `bots.info` are called for a poster recall
has not looked up since serve started, and a mentioned user is looked up
only when recall does not yet know the name. `auth.test` is called once when
the instance first authenticates and once per authentication retry. Once per
`rescan_period`, each included conversation also costs its rescan's requests
and, with D shorter than the horizon, the re-read of the horizon older than
D. To compare these costs with the derived 60-minute figures, multiply a
per-cycle cost by the cycles per hour (30 at the default `cycle_interval` of
`2m`) and a per-period cost by the periods per hour (4 at the default
`rescan_period` of `15m`). This is arithmetic on the defaults, not a measurement.

## Reading the request counts

Only admin sees the counts. Run the
[admin status check](health-checks.md#admin-status-check) as admin
([Admin through the CLI](secrets.md#admin-through-the-cli)). Select the
connector by `name`, then its Credential by `key`: counts are at
`connectors[].credentials[].request_counts`. A Slack instance's one key is
its configured `token_key` name, such as `slack_work_token`, never the token
value. Without `--json`, select the same `CONNECTOR` and `KEY` in the
`CONNECTOR KEY METHOD REQUESTS_LAST_60_MINUTES BUSIEST_MINUTE` table after the
connector table. Read each Credential's figures separately. Field definitions,
the counting window and cycle-flush lag are in
[Connector deployment status](../reference/status.md#connector-deployment-status).

## Rate limited and `auth`

- **`rate_limited`:** Slack answered HTTP 429. The connector waits out
  Slack's `Retry-After` for that method and retries the call, so nothing is
  skipped and no action is needed. Status shows `rate_limited` (and
  `"rate_limited": true`) until a cycle meets no limit or a successful
  panic health write
  ([ingester-serve.md, Isolation and restart](../architecture/ingester-serve.md#isolation-and-restart))
  clears it. Waiting for room under the client or shared [cap](#rate-limits)
  alone does not set `rate_limited`. The Retry-After hold applies only to that
  method on this client, and retries still need room under the caps; the hold
  does not clear earlier requests. Repeated 429s can mean Slack's
  real limit is lower than the documented tier, or something else shares
  the app's limit; re-check the tiers ([Rate limits](#rate-limits)).
- **`auth`:** Slack refused the token, or the secrets file has no valid
  token under the instance's `token_key` (the detail names the key, never
  the value). The instance stops polling and the ingest path reads
  `not_operational`; indexed data stays queryable. Check that `token_key`
  names the secrets-file key and the token starts `xoxp-`, not a rotating
  app's `xoxe.xoxp-`. Status should show `admin secret: present`; otherwise
  check [Secrets file states](secrets.md#secrets-file-states) for a loading
  problem. Fix the token in the secrets file
  ([Step 2](setup.md#step-2-install-the-app-and-store-the-token)). Polling
  resumes after authentication succeeds, with no restart. The runner retries
  at most once every 5 minutes; requests still wait for room under the
  [caps](#rate-limits)
  ([Connector health and backfilling](availability.md#connector-health-and-backfilling)).
  Some `auth` codes concern one channel, such as `ekm_access_denied` and
  `team_access_not_granted`, yet stop the whole instance: clear them by
  removing that channel from `channels`, not by changing the token
  ([ingester-slack.md, Which conversations](../architecture/ingester-slack.md#which-conversations)).

## The budget measurement

**Operator-only** ([operator-only steps](setup.md#operator-only-steps)).
Once every included conversation's backfill is `complete` in the
[admin status check](health-checks.md#admin-status-check), let the instance
run for at least 60 minutes, then select its Credential key in the
[admin request counts](#reading-the-request-counts). For each method of that
Credential, compare `last_60_minutes` with the derived 60-minute comparison
and `busiest_minute` with its enforced half-floor cap
([Rate limits](#rate-limits)). A 60-minute window that contains a full poster
refresh is part of steady state. Record the counts and the comparison per
instance, Credential key and method in the
rollout notes, never in the repo. Keep different Credentials' counts separate.
When the per-cycle thread re-read does not fit, lower D
([How D is set](#how-d-is-set)).
