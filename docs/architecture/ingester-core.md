# Ingester: the generic connector core

Part of the ingester architecture ([ingester.md](ingester.md)).

---

## 1d. The generic connector core

Scheduling, backfill, per-conversation cursors, catch-up, idempotent
re-delivery, edit detection and per-instance health live in core, never in a
connector, so every connector is driven the same way.

### What lives where

- **The cycle runner**, [`internal/connector`](../../internal/connector/runner.go).
  One `connector.Runner` per instance, from `connector.NewRunner` with the
  connector core, instance name, connector and `connector.Settings`
  (`BackfillBudget`, `PosterRefreshPeriod`, and `MembershipMaxAge` for the
  selection view, zero meaning `core.DefaultMembershipMaxAge`, 15 minutes).
  It owns the cycle order, the backfill budget, the choice of poster refresh
  and failure isolation. `Runner.Run` runs a cycle every interval, start to
  start on the core clock; an overrunning cycle is followed at once by the
  next. `connector.RunAll` runs every instance concurrently and
  `connector.CycleAll` one cycle of each in turn. The caller supplies
  settings and interval.
- **The connector core**, `core.ConnectorCore` and its per-instance handle
  `core.ConnectorInstance` (`connector.go`, `connector_messages.go`,
  `connector_posters.go`). Every store effect of a cycle goes through it, so
  the runner needs no store access.
- **The clock.** `core.Clock` stamps every observation, and the runner's
  budget, refresh period and interval and the view's freshness use it too.
  Production uses `core.WallClock`; tests inject one with
  `core.WithConnectorClock`.
- **The connector** reads its source and reports the present
  ([ingester.md §1.3](ingester.md#13-report-the-present-recall-keeps-history)).

### Tenant binding

At construction, `NewRunner` hands a `TenantBinder` connector its
`ConnectorInstance.BindTenant` callback through `UseTenantBinder`, before any
cycle or reauthentication call. The connector submits a native source-account
ID; core validates every candidate with `internal/ident` and passes it, the
instance name and the core clock's time to `store.BindConnectorTenant`.
The first valid binding is durable; later valid calls return that authoritative
ID, even when the candidate differs. Validation failure changes nothing and
never discloses the rejected value. A candidate for one instance never consults
another's Tenant, so two instances can bind different accounts independently.
For transaction and lifetime rules, see
[persistence](ingester-persistence.md#credential-tenant-and-purge-schema-022).
Connectors without `TenantBinder`, including JSONL, need no adaptation and gain
no Tenant.

### The cycle

Before source work or an authentication-retry wait, finish any running
[Cutover Purge](#cutover-purge), including before reauthentication and
`StartCycle`.

Each cycle of one instance, in order:

1. **Listing, purge, membership and posters.** `StartCycle`; for a selector,
   `UseSelectionView`; then `Conversations`, whose list becomes the included
   set. Fix an eligible purge and finish it before refreshing membership.
   A membership refresh for every included conversation in ascending ID
   order (a partial report with an error is applied and its attempt recorded
   as failed). Then a poster refresh:
   - **full** on the first cycle after the process starts and whenever
     `PosterRefreshPeriod` has elapsed since the last successful full refresh
     (zero means every cycle), with `All` set and every known poster ID;
   - otherwise only the **posters observed** since their last refresh
     (authors and mentions of messages stored or edited, members that became
     current) plus those a `PosterChangeReporter` names, each once, in
     ascending order; no request when there are none.

   The observed set lives in memory (hence the full refresh after a start);
   a failed refresh keeps it for the next cycle.
2. **Polling.** Every backfill-complete conversation is fetched from its
   cursor, page after page, until `CaughtUp` or no progress.
3. **Backfill.** Conversations still backfilling get one page each per
   round, round-robin in ascending ID order, until all caught up or made no
   progress, or the budget is spent. A conversation with no state starts at
   an empty cursor and is backfill-complete at its first `CaughtUp`, polled
   from the next cycle.
4. **End.** `EndCycle`, the cycle condition and eligible list exclusions,
   Credential reports, then health and request counts. A cycle stopped by
   `auth` still finalizes (`EndCycle` and the condition too, unless
   `StartCycle` was refused). Listing and selection failures also finalize
   before the health write.

For a `CredentialReporter`, sampling follows the last cycle method, even on
failure. Failed `StartCycle` or `Reauthenticate` is sampled immediately;
successful reauthentication runs the full cycle before sampling. Core records
the reports atomically with that cycle's health, replacing the instance's
previous reports ([persistence](ingester-persistence.md#credential-tenant-and-purge-schema-022)).
A cycle that only waits for authentication records health and request counts
without sampling or replacing reports. Every cycle health write preserves the
Tenant.

**No progress.** A page whose cursor equals the cursor it was fetched from
makes no progress: its messages are stored, and that conversation is fetched
no further this cycle. This stops a connector that keeps returning one
position from looping within a cycle.

**Why this order.** Membership and poster refresh precede message work, and
polling precedes backfill. The one-time purge comes first so unfinished
conversations cannot gain membership or be read. Otherwise current state
takes priority over historical work; actual refresh spacing depends on
[cycle duration](ingester-slack.md#cycle-timing).

### Cutover Purge

Only a connector implementing `ingest.ExhaustiveLister` opts into this
one-time cleanup; Credential reporting and Tenant binding alone do not.
JSONL has no purge. Before the first listing is recorded, core atomically
creates `pending` with the **Cutover Population**: every conversation the
instance then stores, previously deselected ones included. This population
never grows or gets recaptured after a restart.

Only a successful current-cycle listing, recorded by core and reported
exhaustive by the connector, can fix the **Purge Set**: saved population
minus that listing. Later-added conversations never enter it. A failed,
missing or partial listing fixes and deletes nothing. If the candidate is
the whole nonempty population, core durably records a refusal with its time
and population size, keeping `pending`, the population and data. Normal
ingest continues; each later eligible cycle re-evaluates, with no override.

Safe fixing atomically saves the set, original count and fix time and clears
the population and refusal. An empty set becomes `done` immediately,
including when an initially empty population acquired conversations during
pending cycles. Otherwise it becomes `running`: the original count stays
fixed while [bounded, spaced batches](ingester-persistence.md#lifetimes)
consume the unfinished rows. Completion is a separate durable commit after
the last deletion; recovery from that gap needs no further deletion batch.
A restart never rebuilds the fixed set, and `done` is permanent.

The runner finishes a newly fixed purge before membership and resumes a
running one before any source work or auth wait. No unfinished-set
conversation is included, read or given membership, even through failure
cleanup. A purge store error fails only this instance's cycle as `internal`
in its report and health, even if finalization discovers `auth`. A started
cycle still finalizes and samples reports; discovered auth schedules the
usual later wait/retry after purge recovery. The next cycle resumes from
committed progress. Other instances keep ingesting. Purge state is independent
of health: rate-limit marks and recovered-panic health writes preserve it too.
Message-ingest and upgrade gates do not block the purge.

Ordinary chunk and embed workers defer work for unfinished-set conversations.
Their chunk and vector writes check membership in the write transaction,
so even an in-flight attempt cannot replenish chunks between chunk-only
purge batches. Existing chunks can then drain before items, without assuming
the embedder ever succeeds; the batch caps stay unchanged. Deferred jobs
complete as missing-item work after deletion. The
[worker gate](ingester-chunk-worker.md#cutover-purge-deferral) describes
requeueing, polling delays and synchronous drain behavior. The upgrade
engine's vector writer is unchanged: it creates no chunk rows, and purge
batches delete its target-model vectors too.

After `done`, listings never purge again. Ordinary deselection retains data
and cursors; a purged conversation listed later gets new storage and is
backfilled under current rules.

### Selection and deselection

The `included` flag is exactly the latest successful listing:
`ConnectorInstance.SyncConversations` sets it on every listed conversation
and clears it on every other (`store.SyncIncludedConversations`). For Slack,
ordinary Reader membership loss omits a conversation when no complete
Reader listing includes it. A failed Reader's exclusive conversations can
also leave a successful partial union; shared conversations continue through
healthy Readers ([Reader listings](ingester-slack.md#which-conversations)).

- **A deselected conversation is not read**: no membership refresh, poll,
  backfill or status row.
- **Ordinary deselection deletes nothing**: items, posters, names,
  memberships, snapshot state, cursor and thread state stay. The separate
  [Cutover Purge](#cutover-purge) retains its own lifetime rules.
- **Its items become admin-only once its membership is stale**, since its
  snapshot is no longer refreshed
  ([read-path-visibility.md, Admin-only](read-path-visibility.md#admin-only)); it also leaves the
  selection view then.
- **A failed listing changes nothing.** A failing `Conversations` or
  selection view fails the cycle before the sync.
- **Listing a retained conversation again resumes it** from its stored cursor,
  with nothing fetched twice. A never-listed conversation leaves no record.

### The backfill budget

`BackfillBudget` bounds step 3's clock time from the start of that step.
Before each backfill page the runner checks the time spent; once it reaches
the budget no further page starts. A page in flight finishes, so a cycle can
overrun by one page. Zero means no backfill page starts. The budget never
cuts membership, poster refresh or polling.

### Cursors and catch-up

Each conversation has one durable, opaque cursor, stored verbatim. Core
stores a page's cursor (`ConnectorInstance.RecordPageProgress`) only once
every message of the page is stored, and marks backfill complete when it
reports `CaughtUp`. The page's thread marks and pruning are recorded in the
same transaction, so a mark never moves without its replies stored. Its
presence reports are applied after its messages and before its cursor. A
failed or gate-refused page leaves cursor and marks unchanged and is fetched
again; a report re-applied with it deletes nothing more.

After any outage (serve, a sidecar, an upgrade window), retained conversations
resume from stored cursors, and a partly stored page is re-fetched harmlessly.
**Backfill and polling share one path**: the same `Fetch`, cursor and message
path; only the step and the budget differ.

### The message path

Every connector message goes through `ConnectorInstance.ApplyMessage`, which
emits through `core.IngestSink`, whose ingest gate is checked before any
store access ([ingester.md §2](ingester.md#2-the-upgrade-window)). An item is identified
by (source, external ID): the instance name and the connector's
`ExternalID`. Outcomes (`core.MessageOutcome`):

| Message | Stored state | Effect | Outcome |
| ------- | ------------ | ------ | ------- |
| new | not held | One transaction: the item (with its metadata, FTS row and chunk and embed work), any thread regroup or late-root re-key ([ingester-chunk-worker.md §1g](ingester-chunk-worker.md#thread-keys)), its `connector_items` row (raw-text hash, author name at ingest), posters for author and mentions, the author-name accrual, and fetched count + 1 | `created` |
| new or edit | held, same raw-text hash | Nothing, no error: an idempotent re-delivery | `unchanged` |
| new or edit | held, different hash | One edit-propagate row, with the new hash stored in the same transaction | `edited` |
| delete | held | One delete-propagate row and fetched count − 1 | `deleted` |
| delete | held, delete already recorded | Nothing; a delete is counted once | `unchanged` |
| edit or delete | not held | Nothing | `ignored` |

- **Idempotent re-delivery** makes durable cursors safe: re-fetching a page,
  or a source that can only re-read a window, never duplicates anything.
- **A deleted message leaves no trace** (no tombstone), so a later
  re-delivery is new again, exactly once.
- **The author name at ingest is recorded only on creation.**
- **Only included conversations.** A message for an unknown or excluded
  conversation is refused (`core.ErrConversationNotIncluded`) and records
  nothing, no poster included.

### Connector edit detection

Edits are decided on the **raw source text**: core hashes `Text` with
`core.RawTextHash` (SHA-256, hex) and compares it with the stored hash; only
a difference replaces the searchable text, through an edit-propagate row.
The new hash is stored with that enqueue, so re-delivering the edited text
before propagation enqueues nothing more. A `MessageNew` re-delivering a held
message is judged the same way, so a connector that can only re-read the
present still has its edits detected. The raw text is used because the
searchable text is derived and can change when the message has not. The hash
is persisted because `recall` stores only the searchable text. The render
step follows the same rule
([ingester.md §1.1](ingester.md#11-the-connector-contract)): a mentioned poster's rename
never creates an edit or a re-render.

### Presence-derived deletes

The runner hands each presence report of a stored page to
`ConnectorInstance.ApplyPresence`
([`connector_presence.go`](../../internal/core/connector_presence.go)) after
the page's messages and before its cursor. The decision is generic: core
knows only the range, the conversation, each item's stored thread key and the
external-ID composition.

- **Candidates are inside the range only**: connector items (never legacy)
  of the instance and conversation whose stored time lies in `[From, To]`;
  for a top-level report, items that are no reply (no thread key, or their
  own ID as key); for a thread report, items keyed to the root, other than
  the root.
- **Whole seconds.** Item times are whole seconds, so an item counts as
  inside only when its whole second is; a straddling second is never
  deleted. A connector with finer times starts `From` on a whole second and
  ends `To` one nanosecond before one.
- **The absent are deleted through the message path**, exactly like a
  `MessageDelete`, so a repeated report changes nothing. The runner counts
  them (`PresenceDeleted`).
- **Gated like a message**: core checks the gate before reading and before
  each delete; a refused report deletes nothing more.
- **Refused like a message**: an invalid conversation, root or present ID, a
  missing bound or `From` after `To` is `malformed_source` and deletes
  nothing; an excluded conversation is refused. A failed report fails its
  page.

Candidates come from a read-only query (`store.ConnectorItemsInRange`); there
is no schema of its own.

### Errors and isolation

A failure in one conversation never stops the others, and one instance's
failure never reaches another (each has its own runner; serve runs each in
its own recovered loop, [ingester-serve.md §1j](ingester-serve.md#isolation-and-restart)).

| Failure | What is recorded | Effect on the cycle |
| ------- | ---------------- | ------------------- |
| Purge initialization, fixing/refusal, deletion or completion | Health `internal`; no failed membership snapshots | This instance stops; next cycle retries from durable state |
| Any call failing with `auth` | Outside a purge failure, health `auth` with the connector's detail and a failed snapshot for every included conversation not yet refreshed, rows unchanged | The cycle stops; later cycles wait to retry (below) |
| `StartCycle`, building the selection view (`internal`), or `Conversations` (including an invalid list) | Health; a failed snapshot for every stored included conversation; no included flag changes | The cycle stops; `EndCycle` still runs after a view or listing failure |
| The poster refresh (call, applying reports, or listing known posters) | Health set to the class; no report applied; observed set kept; a failed full refresh is not counted | The rest runs; not successful |
| `EndCycle` | Health class and detail follow the failure precedence below | Work done stands; not successful |
| A cycle condition | Health state set to it unless an instance-wide failure, `degraded` or `backfilling` outranks it | None: still successful |
| `Membership` with no report, or an invalid report | That conversation's failed snapshot attempt; rows unchanged | Others continue |
| `Membership` with a partial report | The rows applied; a failed attempt recorded, last successful snapshot unchanged | Others continue |
| `Fetch`, an invalid message, a render-step error, a failed presence report, or a store failure on a page | That conversation's last error class; cursor unchanged | That conversation is skipped for the rest of the cycle |

A message or report whose conversation ID differs from the one being fetched
is `malformed_source`.

**Health.** One `connector_health` row per instance. Its state is the first
that applies:

1. the cycle's instance-wide failure class and detail (`auth` replaces an
   earlier failure except a [purge store failure](#cutover-purge); otherwise
   the first);
2. `degraded`, when a reported Credential is Failing;
3. `backfilling`, while any included conversation is backfilling;
4. the cycle condition's class and detail;
5. `rate_limited`, when the cycle met a rate limit;
6. `ok`.

`degraded` is successful and records no detail; Credential reports explain the
partial failure. When every non-duplicate Credential is Failing, the connector
must return the instance-wide failure itself; the runner never infers its
class from reports. A connector without `CredentialReporter` never becomes
`degraded` and retains its existing behavior.

Under `backfilling` the condition's detail is still stored. The rate-limited
flag is stored beside the state, so it stays visible under any state. A cycle
whose listing succeeded and was recorded replaces the list warning, whatever
the state. A cycle with no instance-wide failure is successful and stamps the
last successful cycle; a successful full refresh stamps its own time. A gate
refusal does not change health.

### Authentication failures

Slack returns `auth` to the runner only when every non-duplicate Reader is
Failing in a credential state. Healthy Readers keep working through partial
failure; the connector chooses and latches any total failure as described in
[Reader authentication](ingester-slack.md#reader-authentication).

When the source refuses the credentials, the instance stops working its
source and retries on its own, with no restart. The runner uses the shared
`ingest.AuthRetryInterval` (5 minutes on the core clock):

- **The failing cycle stops.** Outside a purge failure, any `auth` failure,
  instance-wide or one conversation's, becomes the instance-wide failure;
  health is `auth` with a detail naming where the credentials come from,
  never a value.
- **After purge recovery, while it waits, no cycle method is called.** Each
  cycle records a failed snapshot attempt per included conversation, health
  for the authentication or retry failure being waited on, and request
  counts. It preserves Credential reports and is not successful.
- **At most one retry per 5 minutes**, through `Reauthenticate` or else a
  full cycle. Success runs the cycle at once from the stored cursors and
  marks. A failed retry of any class waits another 5 minutes and shows its
  class.
- **A restart retries at once**, since a fresh runner carries no wait.
- **Retained items stay queryable.**
- **Membership ages out**: no snapshot succeeds, so past `membership_max_age`
  the conversations become admin-only
  ([read-path-visibility.md, Admin-only](read-path-visibility.md#admin-only)) until the first
  successful snapshot after recovery.
- **The ingest path is not operational** while in `auth`
  ([ingester-serve.md, The ingest-path rules](ingester-serve.md#the-ingest-path-rules)).

### Rate limits

Source retry instructions are honoured and shown, without skipping unread
data.

- **The connector owns the retry instruction.** Slack keeps per-Reader,
  per-method holds and chooses between failover, instance-wide waiting and
  conversation-step deferral ([Reader choice and failover](ingester-slack.md#reader-choice-and-failover)).
  The runner does not own or wait on Slack holds.
- **Shown at once.** The first limit a cycle meets writes health immediately
  (`ConnectorInstance.MarkRateLimited`): the flag is set, `ok` (or no health)
  becomes `rate_limited`, and any other state is kept. If that write fails,
  later reports in the cycle retry it until one succeeds, at most once per
  cycle. The mark preserves Credential reports, the Tenant and cycle timestamps.
- **What marks the instance**: an observer report, or any `rate_limited`
  failure, instance-wide or one conversation's (which also stays that
  conversation's error class), since requests are never per conversation.
- **Kept and cleared**: a cycle that met a limit records the flag with its
  health; the first cycle that meets none, or a successful panic health
  write, clears it.
- **No cursor moves past data not fetched.**
- **Not an ingest-path failure by itself**, unless no cycle succeeds within 5
  minutes.

### Request accounting

A `RequestCounter` connector's requests are recorded durably per instance,
Credential and method, never per conversation. Persistence and window policy
are in [ingester-persistence.md §1c](ingester-persistence.md#request-counts-and-the-rate-limited-mark-013-022).

- **When**: at the end of every cycle, waiting cycles included, and when the
  loop stops; a flush after cancellation uses a detached context bounded to
  5 seconds.
- **What**: counts with a missing or invalid Credential name, blank method,
  no minute or count below 1 are dropped first. One warning per runner echoes
  no submitted values; valid peers still flush. Pending merges and retries
  retain Credential, method and minute identity. Only a failed store write
  keeps counts for the next flush, minus minutes that left the window.
- **At read**: the 60-minute sum and busiest minute are computed per
  Credential and method, on the status call's clock, so they age without a
  write. A minute is the one the request was sent in, on the connector's clock.
- **Lag**: mid-cycle figures exclude that cycle's requests, and counts not
  yet written when a loop panics are lost.
- **Who sees them**: admin only, in status
  ([ingester-serve.md §1j](ingester-serve.md#health-is-durable-state)).
