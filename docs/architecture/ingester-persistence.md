# Ingester: connector identifiers and persistence

Part of the ingester architecture ([ingester.md](ingester.md)): the identifiers connector
instances use (§1b) and the persisted state behind them (§1c).

---

## 1b. Connector identifiers

Every identifier rule lives in [`internal/ident`](../../internal/ident/ident.go),
which imports only the standard library. As a leaf, the core cycle, every
connector, config loading and the CLI and MCP bindings all import the same
rules (a binding may import it, though not `internal/ingest`). Its errors
never echo the rejected value; a caller that may show the value adds it, and
config loading never does.

### Instance names

An operator-chosen name of 1 to 32 characters, each a lowercase ASCII
letter, digit, `-` or `_`, so it never contains `:`. `slack` is reserved (the
source of legacy Slack items an older database may hold). Two workspaces of
one kind are two instances.

### Poster IDs and conversation references

A poster ID is `<instance>:<native-id>` (`work:U0EXAMPLE01`), and a
conversation reference has the same form (`work:C0EXAMPLE01`); the native
part is the immutable ID the source reports.

- **Parsing splits at the first `:`.** The instance part must be a valid
  name. The native part may contain `:` and must be non-empty, valid UTF-8,
  and free of whitespace, control and invisible format characters (Unicode
  `Cf`).
- **Comparison is bytewise**, with no case folding or normalization.
- **Names never produce IDs.** A display name never creates, changes or
  selects a poster ID.

### Connector external IDs

Stable and unique within the instance. JSONL items use
`<conversation-id>:<message-id>`, unambiguous because JSONL conversation and
message IDs may not contain `:`
([ingester-posters-jsonl.md, The `:` rule](ingester-posters-jsonl.md#the--rule)). Slack items use
`channelID:ts` from `slack.ExternalID`.

### Item mapping

| Column | Value |
| ------ | ----- |
| `source` | the instance name |
| `scope` | the conversation's native ID |
| `author` | the author's poster ID |

So the existing `--source`, `--scope` and `--author` filters
([query.md, Filter flags](../reference/query.md#filter-flags)) select by instance,
conversation and exact poster with no new filter code.

---

## 1c. Connector persistence

Connector state lives in
[`007_posters.sql`](../../internal/store/migrations/007_posters.sql) and
[`008_connector_state.sql`](../../internal/store/migrations/008_connector_state.sql),
extended by 011 to 014 and 022 below. Existing migrations remain
byte-unchanged. Migrations 009 and 010
belong to the read path ([read-path-visibility.md](read-path-visibility.md));
015 (the Topic store) and 016 (`topic_query_log`) are not connector state,
and their SHA-256 digests are pinned in `internal/store/schema_test.go`, so a
later schema need takes a new forward migration with the next free number.
Migration versions must be unique and contiguous. Each migration's header
lists which rules the schema enforces and which it leaves to the application;
this section gives the invariants and reasons.

### Posters, names and the observation sequence (007)

- **`posters`**: one row per poster ID. ID, instance and native ID are
  immutable; the bot and gone flags are each true, false or unknown.
  `current_name` comes only from poster reports, never a message's author
  name. Linked source identities are not stored: by rule they are exactly the
  poster's own ID.
- **`poster_names`**: accrued names, one row per (poster, name), trimmed and
  NFC-normalized with case kept, unique bytewise (`Alice` and `alice` are
  two). Each holds first- and last-seen times and observation sequence
  numbers, and `lookup_form`: NFKC, case folded, combining accents removed,
  trimmed, internal whitespace collapsed, one leading `@` removed. Name
  lookup applies the same function to queries. It is the only stored
  normalized form; other forms would take their own additive migration.
- **`observation_sequence`**: one durable counter that only increases and is
  never reset or reused. Every observation takes its next value, and first-
  and last-seen order comes from it, not timestamps, so same-second
  observations order correctly. Times are `recall`'s observation times in UTC
  unix seconds.

### Conversations, ingest state, items, memberships and health (008)

- **`conversations`**: one row per reference, with instance, native ID,
  current name, kind and `included` (whether the connector currently lists
  it).
- **`conversation_ingest_state`**: per conversation, the connector's cursor
  (stored verbatim, never interpreted), backfill completeness, last
  successful sync, last error class, and `fetched_count`: distinct messages
  fetched and not since seen deleted, thread replies included, excluding
  exactly the messages the connector skips, so it equals the stored count
  when nothing is lost.
- **`connector_items`**: per connector item, the raw source text's hash
  (what edit detection compares) and the author name at ingest. Written with
  the item and removed with it, so a later re-delivery is a new message.
  Legacy items have no row.
- **`memberships`**: per (conversation, poster), first-seen, last-seen and a
  current flag. **`membership_snapshots`** keeps per-conversation snapshot
  state: the last successful snapshot and its completeness, and the last
  attempt's time, result and error class. A failed snapshot leaves
  memberships unchanged unless it returned a partial report, whose rows are
  applied while the attempt is still recorded as failed. After an incomplete
  report, a poster neither listed nor confirmed absent is not current.
- **`connector_health`**: per instance, its state (`ok`, `degraded`, `backfilling`
  or an error class), optional detail, last successful cycle and last full
  poster refresh.

### The thread-key index (011)

- **`items_by_thread_key`**: a partial index on items by (source, scope,
  thread key), the key read from the item's metadata, serving both lookups
  by thread key ([ingester-chunk-worker.md §1g](ingester-chunk-worker.md#thread-keys)).
- **Only rows with a key.** It covers items whose metadata is valid JSON with
  a thread key; an item whose metadata is not JSON is never passed to the
  JSON function, so its insert still succeeds.
- **Derived, not a column**, so the insert and the late-root re-key need no
  second write that could drift.
- SQLite uses such an index only when a statement spells the same expression
  and guard, so the store's lookups keep them verbatim, pinned by a store
  test.

### Per-root thread state (012)

- **`connector_thread_state`**: per (conversation, thread root) inside the
  connector's thread horizon, the root's time and its **mark**: the latest
  reply recall has fetched (which may be a skipped reply, or the source's
  latest reply for a thread whose replies up to it no longer exist).
  Source-neutral, compared only by time, kept to the nanosecond.
- **Why**: a polling connector fetches a thread's replies only when the
  source says it moved past what recall fetched, and that must survive a
  restart ([ingester-slack-history.md, Thread state: the mark](ingester-slack-history.md#thread-state-the-mark)).
- **Rules**: a mark only moves forward, and is written only by the runner,
  with a page's cursor in one transaction after every message of the page is
  stored. Rows of roots that leave the horizon are pruned, which removes
  thread state only, never an item. Connectors reach it only through
  `ingest.ThreadState`.

### Request counts and the rate-limited mark (013, 022)

- **`connector_credential_request_counts`** (022): one count per (instance,
  Credential, method, UTC minute). The schema requires nonempty instance,
  Credential and method, a whole minute and a positive count. A Credential
  is a configuration name, never its value; no column names a conversation.
- **`connector_rate_limits`**: one row per instance while it is rate limited,
  holding when the current limit was first recorded; no row means not
  limited. A table of its own, not a `connector_health` column, so 008 is
  unchanged and the migration stays re-runnable.
- **Why durable**: status reads both on every call, so both surfaces agree,
  even with serve down, and counts survive a restart.
- **Count writes and window**: the store validates the entire batch before
  inserting or pruning, including instance and Credential names, and never
  echoes a rejected value. Additive upserts only increase a row's count.
  The same transaction prunes that instance's rows across all Credentials
  before the current UTC minute minus 59 minutes; readers ignore older rows
  between flushes. These write and ageing rules are application-enforced.
- **Rate-limit writes**: a row is written only with the instance's health,
  in the same transaction: inserted at the first limit a cycle meets, never
  replaced (so it keeps the limit's start), deleted by a cycle that meets none
  or a successful panic health write
  ([ingester-serve.md, Isolation and restart](ingester-serve.md#isolation-and-restart)).

### The list warning (014)

- **`connector_list_exclusions`**: per (instance, poster ID), each partner
  the last recorded listing left out only because an operator list does not
  name it (for Slack, the bots `dm_bots_only` leaves out). No row means no
  warning; the count is the row count. The schema refuses an empty instance
  and a poster ID not of the form `<instance>:<native>`.
- A table of its own, as for 013, and **no foreign key to `posters`**: a
  left-out partner is usually unknown to recall, and recording the warning
  creates no poster, conversation or membership.
- **Why durable**: status reads it with health on every call, so both
  surfaces agree and the warning survives a restart until the next listing.
- **Rules**: written only with the instance's health, only in a cycle whose
  listing succeeded, replacing every row of the instance (an empty set
  clears them); other cycles keep them. Core composes each poster ID
  (`ConnectorInstance.PosterID`), dropping a native ID that composes none
  without echoing it, and the store rejects, unechoed, an ID not of the
  instance.

### Credential, Tenant and purge schema (022)

[`022_connector_credentials.sql`](../../internal/store/migrations/022_connector_credentials.sql)
creates the count table above and the five tables below. It drops
`connector_request_counts` with `IF EXISTS`; the old counts are not carried
over. It retains `connector_rate_limits` and `connector_list_exclusions`.
A version-21 upgrade preserves the other schema and rows, including pending
work and its index. Every new table uses `IF NOT EXISTS`; rerunning 022
preserves the schema and rows.

| Table | Identity and purpose |
| ----- | -------------------- |
| `connector_credentials` | One report per (instance, Credential): state, optional poster ID, duplicate-of name and needed scope, replaced with cycle health. |
| `connector_tenants` | One Tenant and binding time per instance, inserted once and never changed or deleted. |
| `connector_purges` | One purge per instance: state, last refusal time and population size, fixed-set time and original count, and completion time. Completion is permanent. |
| `connector_purge_population` | One row per (instance, conversation reference) in the saved Cutover Population, held while pending and removed when the Purge Set is fixed. |
| `connector_purge_conversations` | One row per (instance, conversation reference) in the unfinished fixed Purge Set, removed as each conversation's purge completes. |

`UpdateConnectorHealth` replaces all reports for its instance atomically with
health, timestamps, rate-limit state and any list-warning replacement. In
`core.HealthReport` and `store.HealthUpdate`, `ReplaceCredentials: true` with
an empty `Credentials` slice clears the reports; false preserves them. Replacing
one instance never changes another's rows. Empty optional fields clear prior
values. Auth-only waits, mid-cycle rate-limit marks and recovered-panic writes
preserve reports.

The store validates the entire replacement before mutation: instance and
Credential names (including `duplicate_of`), unique Credential names,
instance-scoped poster IDs, the closed Credential state set, and needed scopes.
Scopes are nonempty comma-separated names using lowercase ASCII letters,
digits, `:`, `.` and `_`. Validation errors and SQL diagnostics never echo
submitted values; a failure rolls back the whole health write.

`BindConnectorTenant` inserts the first binding and reads the authoritative row
in one write transaction, returning only after commit. A competing or later
valid call returns that row without changing its Tenant or first-bound time
(the core clock's observation time, stored in UTC seconds). There is no update
or delete path. Each call validates the instance name and native Tenant ID
with `internal/ident` before mutation, even after binding; core also validates
the native ID. Rejected values and SQL diagnostics are never echoed. Bindings
are independent per instance and survive restart.

`ListConnectorStatusSnapshots` reads health, Credential rows and Tenants in one
SQLite read transaction, so status cannot mix generations. It retains reports
and bindings without a health row; a Tenant needs neither health nor Credentials.
The [serve join](ingester-serve.md#health-is-durable-state) supplies
configured-but-unrecorded entries and their display order.

The schema enforces unique identities, nonempty required strings and
nonempty optional report strings when present. Refusal time and positive
population size must appear together, as must fixed-set time and a
nonnegative count. Both purge child tables reference the purge and
conversation, and reject conversation references belonging to another
instance.

The application also owns immutable Tenant binding and purge transitions; the
migration header specifies those responsibilities.

### Lifetimes

- Posters and names are never deleted. Memberships and conversations also
  survive item deletion, configuration changes, deselection and a poster's
  gone flag. The sole exception is the explicitly opted-in Cutover Purge
  below, bounded by the saved population above; Credential support alone
  does not opt in.
- A name entry is never removed or rewritten: a trigger rejects any change to
  its name, poster, first-seen time and sequence, and a last-seen sequence
  moving backwards. The last-seen time is unchecked, so a clock stepping back
  cannot abort an observation, and the lookup form is outside the trigger so
  a normalization change can rewrite it.
- Outside the purge, a leaver keeps its membership row with the current flag
  false.
- Connector item data lives exactly as long as its item.
- Credential reports survive restarts until the next explicit cycle-health
  replacement; status hides names no longer configured without deleting them.
- A Tenant and its first-bound time are permanent; all health writes preserve them.
- Outside the purge, a thread-state row lives while its root is inside the
  horizon; ordinary item deletion never removes one.
- A request-count row lives while its minute is in the 60-minute window,
  pruned by the next flush after; a rate-limit row lives from the first limit
  until a cycle meets none or a successful panic health write clears it.

The Cutover Purge removes conversation-owned data from an instance's fixed
Purge Set in [bounded, spaced batches](topics-bounds.md#13-the-row-budget).
It deletes chunks under the conversation's exact (source, scope) first or
with the items, so no stored chunk outlives a purged constituent. Item
deletion includes annotations, connector data, FTS rows and vectors; chunk
deletion includes its FTS rows and vectors. No re-chunk work is enqueued.

The purge then drains per-root thread state and memberships. It removes the
`thread_grouping_generation:` metadata, ingest cursor and fetched count,
membership snapshot and, last, the conversation. The unfinished
`connector_purge_conversations` entry disappears in that same final
transaction. Committed batches survive a stop; the rows and unfinished set
left behind determine the next batch, including after reopening the store.
The purge record stays `running` after the last unfinished entry, leaving
completion to the lifecycle's separate transaction.

Other conversations and sources, posters and names, query logs and results,
Topic query logs, invocation logs, Topics and `visibility.yaml` remain.
Pending work remains too. The chunk and embed workers
[defer unfinished-set conversations](ingester-chunk-worker.md#cutover-purge-deferral)
while the purge runs; the chunk and vector write transactions enforce that
gate. Once items are deleted, their queued jobs complete as missing-entry
no-ops. Vector deletion uses the
[transaction-local model set](topics-bounds.md#13-the-row-budget).
With a recorded upgrade target, other-model leftovers follow
[upgrade cleanup](model-upgrade.md#6-deferred-deletion-and-orphan-cleanup);
legacy target inference also includes leftovers found for the candidates.
Logical deletion leaves vec0's stored bytes in place
([Vector space](topics-remove-cleanup.md#vector-space)); the purge does not
reclaim that space or shrink the database.
