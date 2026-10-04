# Ingester architecture

Scope: how a data source plugs into `recall`; the identifiers and
persisted state that connector instances use (§1b, §1c); and how the
legacy Slack Socket Mode tail and its gap-repair companion keep the
store in sync with the workspace across process restarts, network
drops, and edits/deletes that land while the tail is offline.

Audience: a reader who has NOT read the SRD and needs to explain, out
loud, (a) when gap repair fires, (b) how a downtime edit is detected,
and (c) how a downtime delete is detected. If you cannot answer those
three after reading this document, the document has failed.

Operator setup (env vars, tokens, app manifest) is not repeated here —
see [Operator setup §6](../operator/setup.md#6-slack-app-provisioning) and
[slack-app-manifest.yml](../../slack-app-manifest.yml).

---

## 1. The ingester contract (SR-2.1)

The service core exposes ONE Go interface to which every data source
must conform. It lives in [`internal/ingest/ingest.go`](../../internal/ingest/ingest.go):

```go
type Ingester interface {
    Run(ctx context.Context, sink Sink) error
}

type Sink interface {
    Emit(ctx context.Context, ev Event) error
}
```

The shape is deliberately **push**: the core hands the ingester a
`Sink`, the ingester produces `Event`s and calls `Sink.Emit` per event,
and the sink — implemented in `internal/core` — performs ALL store
effects (canonical item write, FTS write, pending-work enqueue for
propagation). The ingester does not know the store exists.

An `Event` is one of three kinds, and exactly one of the three inner
pointers is populated:

| Kind             | Payload   | Sink behavior                                                                        |
| ---------------- | --------- | ------------------------------------------------------------------------------------ |
| `KindNewItem`    | `NewItem` | Insert items row + FTS row + chunk/embed pending work in one transaction.            |
| `KindEdit`       | `Edit`    | Enqueue an edit-propagate pending row. No in-place mutation, no re-chunk, no re-embed. |
| `KindDelete`     | `Delete`  | Enqueue a delete-propagate pending row. No in-place removal.                         |

Edits and deletes are **enqueue-only** at ingest time by architectural
decision: propagation is E11's job and its input contract is that
queue. The ingester's job ends at `Emit`.

### Why the ingester never imports the store

`internal/ingest/ingest.go` deliberately imports nothing from
`internal/store` — you can grep the tree and see it. That constraint
carries the SR-2.1 extensibility promise: adding a new source is
"implement `Ingester`, wire it in `cmd/recall`", and nothing else.
Query, filter, propagation, and index-maintenance code never change
when a new source lands, because they all live behind the sink in
core. The Slack tail obeys this by taking a `StoredItemsLister`
interface for its reconciler (see §5); the store-touching adapter that
satisfies it lives in [`internal/serve/slackgap.go`](../../internal/serve/slackgap.go),
where importing `internal/store` is allowed.

---

## 1a. ChunkWorker — pending_chunk → chunks table → query path

The table above shows that `KindNewItem` enqueues "chunk/embed pending work
in one transaction" alongside the item write. The chunk half of that work is
drained by the **ChunkWorker** (`internal/worker/chunk.go`), which runs as a
background goroutine inside `recall serve`.

### What it does

For each `pending_chunk` row the ChunkWorker:

1. Resolves the trigger item from its `(source, external_id)` payload.
2. Re-derives the full source+scope batch (all canonical items for that
   source+scope, chronologically ascending) so boundary decisions have
   both neighbours.
3. Applies tier-1 heuristics (time-gap, participant-change thresholds)
   to partition the uncovered suffix of the batch into confident spans and
   unresolved boundaries.
4. Confident spans of two or more items become **chunk rows**
   (`store.WriteChunk`), which record `chunk_text`, `ts_start`, `ts_end`,
   constituent item IDs, and a chunk embedding (produced by the same
   embedder sidecar the embed worker uses). Tier-1 splits at each
   unresolved boundary, so each side becomes its own chunk when it holds
   two or more items; only a one-item side stays a singleton. Before any
   chunk is written, unresolved boundaries are forwarded to the optional
   tier-2 LLM `Resolver` (E8): a no-split verdict merges the two spans, a
   split verdict keeps them apart, and an error sends the row to retry.
   Without a Resolver, the split stands.
5. Marks the `pending_chunk` row complete (or retries on transient failure).

The worker is structurally isomorphic to the embed worker: same
`Start` / `Stop` / `Drain` lifecycle, same in-memory exponential backoff,
same `RequeueInProgress` backstop on restart.

### Idempotency and serialization

Re-draining a row is idempotent. Step 3 skips items that a prior chunker
run already grouped (`ChunkCoveredItemIDs`), so no duplicate chunk row
appears. The covered-item read and the `WriteChunk` commit run in separate
transactions, so this holds only while derivations run one at a time.
The worker therefore serializes each whole derivation (covered read →
partition → Resolver → embed → write) behind one per-worker lock. That
lock is shared by the `Start` pool and any concurrent `Drain` / `DrainN` /
`ProcessOne` caller. Two rows that share a source+scope can't both see the
same items as uncovered. As a consequence, a pool size above one doesn't
parallelize chunk derivation (the default pool is one goroutine). The lock
covers one worker instance only. Two processes chunking the same database
isn't a supported deployment.

### Relationship to the query path

Chunk rows written by the ChunkWorker feed **two** production retrieval legs
in `internal/core/query_chunk.go` (productionized in bug fix b.dog):

- **Chunk FTS leg** (`appendChunkLexicalHits`): FTS5 search over `chunk_text`,
  finding chunks whose aggregate text matches the query even when no single
  constituent item's text does. This fixes vocabulary-mismatch misses
  (b.56k) that the item-side retrieval path cannot cover.
- **Chunk KNN leg** (`appendChunkSemanticHits`): KNN over chunk embeddings,
  reusing the single query embedding already computed by the item semantic
  leg (SR-9 single-embed invariant).

The chunk legs run AFTER the item-side retrieval and chunkification stage;
their envelopes enter the pipeline before the final re-sort so chunk results
rank correctly alongside item results. The existing chunk↔item deduplication
(`dedupChunkVsConstituent`) prevents a chunk and its constituent items from
both appearing in the same result set.

**In short:** without the ChunkWorker draining `pending_chunk` rows, the
chunks table stays empty and the chunk retrieval legs return nothing. A
`recall serve` that comes up with the ChunkWorker disabled silently degrades
to item-only retrieval.

---

## 1b. Connector identifiers

Every identifier rule a connector instance relies on lives in one
package, [`internal/ident`](../../internal/ident/ident.go). It imports
only the standard library. That keeps it a leaf, so the core cycle,
every connector, config loading and the CLI and MCP bindings all
import the same rules. A binding may import it even though bindings
may not import `internal/ingest`. Its validation errors never echo
the rejected value. A caller that may show the value adds it itself,
and config loading never does.

### Instance names

A connector instance is named by the operator. A valid name is 1 to
32 characters, each a lowercase ASCII letter, a digit, `-` or `_`. So
a name never contains `:`, which makes the split rule below
unambiguous. The name `slack` is reserved for the legacy Slack source
(§2 onward) and is never a valid instance name. Two workspaces of the
same kind are two instances, each with its own name.

### Poster IDs and conversation references

A poster ID is `<instance>:<native-id>`, for example
`work:U0EXAMPLE01`. A conversation reference has the same form,
`<instance>:<native-conversation-id>`, for example
`work:C0EXAMPLE01`. The native part is the immutable ID the source
reports.

- **Parsing splits at the first `:`.** The instance part must be a
  valid instance name. The native part may itself contain `:`; it must
  be non-empty, valid UTF-8, and contain no whitespace, control or
  invisible format characters (Unicode `Cf`, such as a zero-width
  space). `internal/ident` enforces this.
- **Comparison is bytewise.** No case folding or Unicode normalization
  is applied, so two IDs are equal only when their bytes are.
- **Names never produce IDs.** A display name never creates, changes
  or selects a poster ID.

### Connector external IDs

A connector item's external ID is stable and unique within its
instance. JSONL items use `<conversation-id>:<message-id>`. That
composition is unambiguous because JSONL conversation and message IDs
must not contain `:`, which is stricter than the native-part rule
above. Slack-sourced items keep the `channelID:ts` composition
described in [External IDs](#external-ids) under §3.

### Item mapping

A connector item maps onto the existing `items` columns as follows:

| Column   | Value                                    |
| -------- | ---------------------------------------- |
| `source` | the instance name                        |
| `scope`  | the conversation's native ID             |
| `author` | the author's poster ID                   |

Why this mapping: the existing `--source`, `--scope` and `--author`
filters ([Filter flags](../reference/surfaces.md#filter-flags)) then
select by instance, by conversation and by exact poster, with no new
filter code. `--author work:U0EXAMPLE01` matches exactly that
poster's messages.

---

## 1c. Connector persistence

Connector state lives in two migrations after `006_invocation_log.sql`:
[`007_posters.sql`](../../internal/store/migrations/007_posters.sql)
and
[`008_connector_state.sql`](../../internal/store/migrations/008_connector_state.sql).
Both add new tables only. Migrations 001 to 006 are byte-unchanged,
and no existing table is rebuilt or altered, so a version-6 database
migrates forward with every row intact.
`internal/store/schema_test.go` pins this. Each migration's header
lists which rules the schema enforces and which it deliberately leaves
to the application. Read the headers for the full set; this section
gives the invariants and the reasons for them.

### Posters, names and the observation sequence (007)

- **`posters`**: one row per poster, keyed by its poster ID. The ID,
  instance and native ID are immutable. The bot flag and the gone flag
  are each true, false or unknown. `current_name` comes only from the
  source's poster reports, never from a message's author name. A
  poster's linked source identities are not stored: by rule they are
  exactly the poster's own ID.
- **`poster_names`**: the accrued names, one row per (poster, name).
  The name is trimmed and NFC-normalized with case kept. Uniqueness is
  bytewise, so `Alice` and `alice` are two entries. Each entry holds
  first-seen and last-seen times and first-seen and last-seen
  observation sequence numbers. It also holds `lookup_form`, the
  SR-8.6 lookup normalization of the name: NFKC, case folding,
  combining accents removed, trimmed, internal whitespace collapsed,
  one leading `@` removed. Name lookup applies the same function to
  queries. `lookup_form` is the only stored normalized form. Later
  name-lookup work that needs other forms adds them in its own
  additive migration.
- **`observation_sequence`**: a single durable counter that only ever
  increases. It is never reset or reused across restarts. Every
  observation takes its next value. First-seen and last-seen order
  comes from these sequence numbers, not from timestamps, so
  observations within the same second still order correctly. Times are
  recall's observation times in UTC unix seconds, not the source's.

### Conversations, ingest state, items, memberships and health (008)

- **`conversations`**: one row per conversation reference, with
  instance, native ID, current name, kind (`public_channel`,
  `private_channel`, `dm` or `group_dm`) and `included`, which records
  whether the connector's selection rules currently include it.
- **`conversation_ingest_state`**: one row per conversation. It holds
  the connector's cursor, which recall stores verbatim and never
  interprets; whether backfill is complete; the last successful sync;
  the last error class; and `fetched_count`. The fetched count is the
  number of distinct messages fetched from the source and not since
  seen deleted, thread replies included. It excludes exactly the
  messages the connector skips, so it equals the stored count when
  nothing is lost.
- **`connector_items`**: one row per connector-ingested item, holding
  the hash of the item's raw source text and the author name recorded
  at ingest. The hash is what connector edit detection compares: an
  edit replaces the searchable text only when the raw text's hash
  differs. The row is written in the same transaction as the item and
  is removed with it when the item is deleted. Nothing remains after
  the delete, so a later re-delivery of the same message is a new
  message. Legacy items have no row.
- **`memberships`**: one row per (conversation, poster), within one
  instance, with first-seen, last-seen and a current flag.
  **`membership_snapshots`** keeps per-conversation snapshot state:
  the last successful snapshot and its completeness, and the time,
  result and error class of the last attempt. A failed snapshot
  records the attempt and leaves memberships unchanged. After an
  incomplete report, a poster the report neither lists nor confirms
  absent is not current.
- **`connector_health`**: one row per instance, with its state (`ok`,
  `backfilling` or an error class), an optional error detail, the last
  successful cycle, and the last full poster refresh.

The schema enforces only part of these rules. The rest, such as closed
value sets, identifier well-formedness and lifetimes, are checked by
the application. The headers of
[`007_posters.sql`](../../internal/store/migrations/007_posters.sql)
and
[`008_connector_state.sql`](../../internal/store/migrations/008_connector_state.sql)
list which rules the schema enforces and which it leaves to the
application, and why.

### Lifetimes

- Posters, names and memberships are never deleted. Item deletion,
  `recall ingest slack forget`, connector reconfiguration and a poster
  going gone all leave them in place. Conversations are kept too,
  because memberships and per-conversation state reference them.
- A name entry is never removed or rewritten. "Never rewritten" covers
  the name, its poster, and its first-seen time and sequence number; a
  trigger rejects any change to them. On each observation the entry
  gets a new last-seen time and sequence number. The trigger also
  rejects a last-seen sequence number that moves backwards, but leaves
  the last-seen time unchecked, so a clock stepping backwards cannot
  abort an observation. The stored lookup form is also outside the
  trigger, because a later change to lookup normalization rewrites it
  in place.
- A member who leaves keeps its membership row with the current flag
  false.
- Per connector item data lives exactly as long as its item (see
  `connector_items` above).

---

## 2. Why Socket Mode

Slack offers two ways to receive events: an HTTP webhook the app
publishes at a public URL, and Socket Mode — an **outbound-only
WebSocket** the app dials from wherever it happens to run. `recall`
picks Socket Mode. The manifest ([`slack-app-manifest.yml`](../../slack-app-manifest.yml))
pins `socket_mode_enabled: true` and declares only bot scopes.

The reasons, in order of weight:

1. **No public inbound endpoint.** `recall serve`'s only listener is the
   MCP Streamable HTTP transport, which binds `127.0.0.1` only
   ([`internal/mcp`](../../internal/mcp/transport.go) hard-codes the bind
   to the `LoopbackHost` constant). A webhook mode would force us to open
   an inbound HTTPS surface for Slack to reach; Socket Mode lets a
   fully-loopback deployment stay fully loopback.
2. **Runs behind NAT / on a laptop.** Development boxes and on-box
   deployments have no reachable public URL. Socket Mode dials out
   and needs nothing but egress 443.
3. **Read-only by construction.** The app carries no interactivity
   block, no user scopes, no DM/MPDM scopes (see the manifest header
   comments). Coupled with the outbound-only transport, there is no
   surface Slack can reach to make `recall` write anything back.

The Socket Mode session is driven by [`slack-go/slack`'s
`socketmode.Client`](https://github.com/slack-go/slack) via a small
seam defined in [`client.go`](../../internal/ingest/slack/client.go):
`SocketConnection` is the interface the supervised tail runs against,
and `SocketFactory` is how a fresh connection is dialed on each
(re)connect. Production wires the real `socketmode.Client`; tests
substitute a five-line fake. The seam exists so `tail_test.go` can
exercise connect / graceful disconnect / dropped-connection reconnect
scenarios without a live WebSocket.

`NewClient` validates the two tokens **structurally** at construction
time (must be present, must carry `xapp-` / `xoxb-` prefixes) and
returns a typed `CredentialError` naming the offending env var if
anything is wrong. Rejected-but-well-formed tokens — Slack replies
`invalid_auth` at handshake time — surface later as
`TerminalAuthError` from the supervised run loop. Both paths take
`recall serve` down non-zero with the operator seeing which
credential Slack rejected.

---

## 3. Event classification and permalink construction

The tail receives raw `socketmode.Event` envelopes. `Classify` in
[`event.go`](../../internal/ingest/slack/event.go) is a pure function
of `(socketmode.Event, Permalinker)` that returns one of four
outcomes:

| Class          | Meaning                                                  | Dispatch                                          |
| -------------- | -------------------------------------------------------- | ------------------------------------------------- |
| `ClassIgnore`  | Not a message; skipped subtype; DM/MPDM; empty content.  | Drop silently.                                    |
| `ClassNew`     | Fresh user or bot message.                               | `MapNewMessage` → `ingest.KindNewItem`.           |
| `ClassEdit`    | `message_changed` envelope.                              | `MapEditedMessage` → `ingest.KindEdit`.           |
| `ClassDelete`  | `message_deleted` envelope.                              | `MapDeletedMessage` → `ingest.KindDelete`.        |

The subtle bits:

### message_changed → ClassEdit

Slack's `message_changed` envelope carries the NEW body under an inner
`.message` field and the ORIGINAL ts under `.message.ts`. Recall's
external ID pins to the original ts (see below), so the classifier
unwraps that: `Message.Ts = inner.Timestamp`, `Message.Text =
inner.Text`. The mapping layer then computes `ExternalID(channel, ts)`
which matches whatever the tail already stored on the original
new-message event, and `Sink.Emit` enqueues an edit-propagate row
against that item.

### message_deleted → ClassDelete

Slack carries the tombstoned ts on `.deleted_ts`. The classifier
returns `Classified{Class: ClassDelete, DeletedTs: msg.DeletedTimeStamp}`;
`MapDeletedMessage(ch, deletedTs)` composes `ExternalID(channel, ts)`
and emits `ingest.KindDelete`. There is no text and no permalink slot
on a delete.

### External IDs

`ExternalID(channelID, ts)` is `channelID + ":" + ts`. The channel ID
is part of the key because a Slack ts is only per-channel unique — a
naive "just ts" key would collide across channels. This composition is
the single source of truth (`mapping.go` defines it; the tail,
backfill, reconciler, and delete-lookup path all call it) so an item's
history cannot silently split in two.

### D1 — permalink construction (no chat.getPermalink)

**Design decision D1.** Permalinks are BUILT, not fetched:

```
<workspace-base-URL>/archives/<CHANNEL>/p<ts-with-dot-removed>
```

The workspace base URL (e.g. `https://acme.slack.com`) is the one
piece the classifier cannot invent. It is discovered once per process
via a bounded `auth.test` probe on the shared bot-token
`*slack.Client` (see `Client.WorkspaceURL` in
[`client.go`](../../internal/ingest/slack/client.go)), cached inside
the `Client` via `sync.Once`, and closed over by a
`Permalinker` closure that `serve.go` hands to the dispatcher and,
transitively, to the classifier (`NewPermalinker` /
`BuildPermalink` in [`event.go`](../../internal/ingest/slack/event.go)).

Rationale:

- `chat.getPermalink` would cost a Web API round trip per new message.
  That is a rate-limit and latency risk on chatty workspaces for a
  URL whose format has been stable for years.
- The URL is deterministic given a `(workspaceBaseURL, channelID, ts)`
  triple. `BuildPermalink` is a pure string operation.
- The `auth.test` probe is bounded by
  `SlackWorkspaceProbeTimeout` (10 s in [`cmd/recall/serve.go`](../../cmd/recall/serve.go)).
  A hung probe (network partition, Slack outage) MUST NOT stall the
  tail: on timeout the tail comes up with an empty-URL permalinker,
  `SourceRef` on new items is empty, and the operator sees the
  warning line. This matches the mapping layer's general
  "graceful-absence for optional fields" rule.
- Slack does not rename workspaces without operator intervention, and
  a `recall serve` restart is an acceptable moment to re-probe.

---

## 4. Gap repair — the full sequence

The tail is not enough on its own: any downtime (process restart,
network drop, planned upgrade window) creates a gap during which new
messages, edits, and deletes happen on the workspace that the tail
never observed. Gap repair is the piece that catches the store up.

### 4.1 When it fires

Every Socket Mode **(re)connect**, without exception. The wiring is
one line: `tail.OnConnect = repairer.OnConnect` (installed via a
closure in [`cmd/recall/serve.go`](../../cmd/recall/serve.go) so the
tail's construction does not depend on the repairer's).

`Tail.observeEvent` in [`tail.go`](../../internal/ingest/slack/tail.go)
flips `TailConnected` to true on `EventTypeConnected` and invokes the
OnConnect hook exactly once per successful connect. That means:

- First `recall serve` start after downtime → connect → repair fires.
- Network drop → reconnect after backoff → repair fires again.
- E15 upgrade window: `Tail.Disconnect()` pauses the tail without
  process exit; `Tail.Reconnect()` (or the natural end of the window)
  resumes it; the following connect fires repair again. (See §7.)

### 4.2 High-water marks

Progress is tracked per-channel in a `MarkStore` (production wires
`*backfill.Marks`, shared with the E12 cold-start backfill so there
is ONE HWM file, ONE staging directory, and one operator surface).
The store implements three operations the repairer needs:

```go
type MarkStore interface {
    Get(channelID string) time.Time
    Set(channelID string, ts time.Time) error
    Snapshot() map[string]time.Time
}
```

Invariants:

- **Strictly-greater fetch semantics.** `GapFetcher` passes the
  channel's HWM as `oldest` with `Inclusive: false`. A message
  exactly at the HWM is by definition already reconciled and will
  never re-emit. See `Fetch` in
  [`gapfetch.go`](../../internal/ingest/slack/gapfetch.go).
- **Atomic advance only on success.** `repairChannel` in
  [`gaprepair.go`](../../internal/ingest/slack/gaprepair.go)
  advances the HWM only after BOTH `Fetcher.Fetch` AND
  `Reconciler.Reconcile` return nil. A failure — network error,
  reconcile error, ctx cancel mid-pass — leaves the HWM at its prior
  value so the next reconnect's repair re-attempts the same window.
- **Never moves backwards.** `backfill.Marks.Set` rejects a ts that
  would advance the mark backwards. That is the invariant the
  "advance only on success" rule relies on to be safe under retries.
- **Empty initial fetch advances the HWM to the fetch-start wall
  clock (must-note).** When a no-HWM channel's bounded initial fetch
  returns zero messages, `repairChannel` in
  [`gaprepair.go`](../../internal/ingest/slack/gaprepair.go) sets
  the channel's new HWM to `fetchStart = clock().UTC()` — the
  moment the pass began — NOT to any value derived from the fetched
  window (there are no messages to derive from). This is what
  prevents subsequent reconnects from repeatedly re-scanning the
  same `now − 30d` fallback window on a permanently quiet channel.
  The `Marks.Set` backward-move rejection means this synthetic HWM
  is also safe under retries: a later fetch that returned messages
  strictly older than `fetchStart` (only possible if the wall clock
  moved backwards) would be rejected, not silently rolled back.

### 4.3 Eligible-channel enumeration (amended D3)

Repair enumerates:

- Every channel with a **stored HWM** (`Marks.Snapshot()` keys) —
  even ones the bot is no longer a member of, so a store row that
  outlived membership is not silently orphaned.
- **UNION** every bot-visible channel that lacks an HWM
  (`EligibleChannelLister.List`, production = `ExecChannelLister`
  shared with cold-start backfill).

The union is deduplicated by channel ID and sorted, so the pass is
deterministic per snapshot. See `buildEligible` in
[`gaprepair.go`](../../internal/ingest/slack/gaprepair.go).

Per channel:

- **Has an HWM** → fetch strictly-after HWM to now, paginated.
- **No HWM** → **bounded initial fetch.** Amended D3 says: Slack does
  NOT expose bot-join time, so the pluggable `ChannelJoinResolver`
  seam has `UnknownJoinResolver` as its **production default** and
  the fetcher falls back to `now − 30d`
  (`DefaultInitialFetchWindow` in
  [`gapfetch.go`](../../internal/ingest/slack/gapfetch.go)). The
  seam is pluggable so a deployment that tracks join times via
  `member_joined_channel` events (or any other defensible source)
  can inject a smarter resolver without touching gap-repair internals.

  **Operator implication (must-note):** for a channel the bot joined
  more than 30 days ago that has never accumulated an HWM,
  gap-repair's initial fetch covers only the last 30 days. Any
  messages older than that window remain **unreachable via gap
  repair** until the slackdump-driven **cold-start backfill** (E12)
  covers them. Gap repair is a downtime-catch-up mechanism, not a
  cold-load path — the two are complementary and share the HWM store
  precisely so one hand-off is coherent.

### 4.4 D2 — retention truncation

If a stored HWM predates the workspace's history-retention horizon,
Slack silently returns only what its retention rules allow. **Design
decision D2**: the fetcher accepts the truncated slice as-is and logs
a warning line naming the channel and the oldest ts returned. Rationale:

- We cannot recover what Slack has expired. Failing the pass would
  strand the composite health signal red permanently on a channel
  whose data is simply gone.
- The operator needs to see the anomaly — hence the warning line.
- The reconciler's window discipline (§4.6) is what keeps a truncated
  fetch from mis-tombstoning half the channel.

### 4.5 Edit detection — hash-based reconciliation (legacy gap repair: no persisted hash)

This section covers the legacy Slack gap-repair path only. Connector
instances compare against a persisted raw-text hash instead (see
`connector_items` in §1c).

For every fetched message whose external ID matches a stored item,
the reconciler compares the STORED verbatim text's SHA-256 against
the FETCHED text's SHA-256. Different hash → dispatch `ClassEdit`
through `DispatchClassified` (the same disallow → resolve →
permalinker → sink pipeline live events use). Same hash → no event.

On this path the hashes are computed **on the fly at reconciliation
time**. Legacy Slack items carry no stored hash: they have no
`connector_items` row, and the `MetadataJSON` blob holds no hash.
Rationale (recorded in the file header of
[`reconcile.go`](../../internal/ingest/slack/reconcile.go)):

- No schema migration coupled to gap-repair rollout / rollback.
- Cost is trivial — a few dozen bytes hashed per stored item per
  repair pass, against network round trips gapfetch is already paying.
- SHA-256 is overkill for the collision requirement (an FNV-64 would
  suffice) but it lives in the standard library, is hardware
  accelerated, and makes the "content changed" comparison
  unambiguously unforgeable.

This is how a **downtime edit** is detected. Ask yourself: message
`M` in channel `C` was posted at ts `T` before downtime, and edited
during downtime. On the next connect, the fetcher's window includes
ts `T` (assuming `T > HWM` — otherwise nothing changed to notice),
the reconciler sees `stored[C:T].Text` and `fetched[T].Text`, their
hashes differ, and an `Edit` event flows to the sink.

### 4.6 Delete detection — external-ID + window discipline

For every stored item WITHIN the fetched window `[windowStart,
windowEnd]` whose external ID is NOT in the fetched set, the
reconciler dispatches `ClassDelete`. Window discipline is
non-negotiable: stored items OUTSIDE the window are NOT deletion
candidates. Their absence from the fetched slice is a property of the
paginator's bounds, not of a Slack deletion. Getting this wrong would
nuke half the channel on every repair, which is exactly the mistake
the discipline prevents.

Window bounds are set by `repairChannel`:

- `windowStart` = `hwm` (when there was one) or `LowerBound` (bounded
  initial fetch) or the fetch's start time as a last resort.
- `windowEnd` = the newest fetched ts (or the fetch start time when
  no messages landed in the window).

`StoredItemsLister.List` is expected to apply the window; the
reconciler re-checks via `inWindow` in
[`reconcile.go`](../../internal/ingest/slack/reconcile.go) so a
slack-loose lister implementation cannot introduce spurious deletes.

This is how a **downtime delete** is detected. Message `M` in channel
`C` at ts `T` existed in the store; during downtime a user deleted
it. On the next connect, the fetcher's window covers `T`, `T` is not
in the returned messages, the reconciler notices `stored[C:T]` is
missing from `fetchedExtIDs`, dispatches `ClassDelete` with
`DeletedTs = T`, and an `ingest.KindDelete` event flows to the sink.

### 4.7 D4 — live-event buffering during repair

**Design decision D4.** Live events that arrive during a repair pass
MUST NOT interleave with the reconciler's dispatch. If they did, a
reconciler emitting a `ClassNew` for message `M` could race a live
`ClassEdit` for `M` and land the edit before the new item, breaking
the "external ID exists before edit" ordering the sink relies on.

`GapRepairer.Run` in
[`gaprepair.go`](../../internal/ingest/slack/gaprepair.go) replaces
the plain `Dispatcher.Run(ctx, tail.Events())` wiring:

1. `OnConnect` sets `repairing = true` and clears
   `gapComplete`.
2. `Run` drains `tail.Events()`: while `repairing`, events are
   appended to an in-memory slice under `mu`; otherwise dispatched
   immediately via `Dispatcher.DispatchEvent`.
3. When the repair goroutine finishes, `finishRepair` drains the
   buffered slice **in arrival order** through `DispatchEvent`, then
   flips `repairing` off — under the SAME mutex the `Run` append side
   uses. That interlock is what keeps a late-arriving live event from
   being dispatched before an earlier-arriving buffered event.
4. `gapComplete` flips true iff every eligible channel repaired
   successfully. A single per-channel failure leaves it false so the
   composite health signal (§5) stays red until a later reconnect's
   repair succeeds cleanly.

Per-channel failures do NOT abort the pass: the failing channel is
logged, its HWM is left untouched, and the pass proceeds to the next
channel. This matches the "GapRepairComplete stays false while any
channel remains failed" rule.

Rapid disconnect/reconnect is handled defensively: if `OnConnect`
fires while a prior repair is still in flight, the new call
short-circuits and the in-flight repair's outcome governs
`gapComplete` for the current connect cycle too. A subsequent
reconnect will trigger a fresh repair.

### 4.8 Known limitations

**Downtime edits/deletes on pre-HWM messages are NOT reconciled by
gap repair.** `conversations.history` is keyed on the message's
creation ts and gap repair fetches strictly-greater than the stored
HWM; Socket Mode has no event replay. So if a user edits or deletes
a message whose creation ts predates the channel's HWM while the
tail is offline, the fetcher's window does not include that ts and
the reconciler never sees the change. The recovery path for that
case is the E12 slackdump-driven **cold-start backfill**, which
walks channel history from the beginning and can rebuild the
canonical state; gap repair is deliberately scoped to the
post-HWM window because that is the only region where a bounded,
frequent, per-reconnect pass can stay cheap. This is an honest
boundary, not a bug — operators who need edit/delete recovery
older than the HWM should run cold backfill.

---

## 5. Health signals (D5)

**Design decision D5.** The ingester package exposes exactly two
independent booleans plus their composite, and NOTHING else. See
[`health.go`](../../internal/ingest/slack/health.go):

```go
type HealthSignals interface {
    TailConnected() bool
    GapRepairComplete() bool
    IngestHealthy() bool // TailConnected && GapRepairComplete
}
```

`Tail.TailConnected` is backed by an `atomic.Bool` flipped in
`observeEvent`. `GapRepairer.GapRepairComplete` is likewise atomic.
Both are lock-free reads on the hot polling path.

E14 is the consumer. E14 will aggregate signals across sources,
render human-facing reason strings, and decide when a transition
constitutes an operator alert — none of which is E13's job. Keeping
the ingester at "one interface, three booleans" is what lets E14
build whatever surface it wants without re-touching E13.

Explicitly out of scope in this package: any status surface, any CLI
/ MCP / metrics wiring, any aggregation across sources.

### Serve posture: gap-repair wiring is fail-fast

`cmd/recall/serve.go`'s `startSlackTail` treats every gap-repair
dependency (slackdump runner, marks store, channel lister, stored-items
lister, fetcher, reconciler, orchestrator) as a hard prerequisite: any
construction failure returns an error and `recall serve` exits non-zero,
naming the missing dependency. There is no "tail up, gap repair off"
degraded mode.

Rationale — matched verbatim to the code comment in `serve.go`: a serve
that comes up with the tail ingesting live events but WITHOUT gap repair
would silently lose every message posted while the process was down —
the exact failure mode this whole subtree was built to fix. The posture
mirrors token validation (invalid credential → fail fast, name the
problem) so an operator sees a specific missing dependency at startup
instead of discovering weeks-later gaps in the store.

The still-defensible "signal absent is not signal green" rule in
`Health` (a nil source reports its signal as false) remains as
defense-in-depth for tests and any future consumer that wires `Health`
without a repairer, but it is not exercised by the production serve
path.

---

## 6. Reuse of the dispatch pipeline

Live events (from the tail) and reconciler events (from gap repair)
BOTH flow through the same
[`dispatch.go`](../../internal/ingest/slack/dispatch.go) entry
points:

- Disallow list check (hot-reloaded per event; SR-2.4).
- Channel-name resolution (`CachedChannelResolver` over
  `conversations.info`; a resolver failure does NOT drop the event —
  the mapping layer accepts an empty channel name).
- Permalinker application (the `auth.test`-derived closure).
- Mapping to `ingest.Event` and `Sink.Emit`.

The reconciler builds `Classified` values directly from slack-go's
Web API `slack.Message` shape and calls `Dispatcher.DispatchClassified`
so no code path is unique to gap repair. That is why the disallow
list, resolver, and permalinker all "just work" for reconciled
downtime edits and deletes.

---

## 7. Interaction with the E15 upgrade window

E15 introduces a controlled upgrade window during which the tail is
taken offline WITHOUT tearing the process down. The Tail exposes
two controls, both safe to call concurrently and idempotent
([`tail.go`](../../internal/ingest/slack/tail.go)):

- `Tail.Disconnect()` aborts the current Socket Mode connection (if
  any) and holds the supervisor offline. `TailConnected()` returns
  false as soon as the current connection's `RunContext` returns.
- `Tail.Reconnect()` releases the pause; the supervisor re-enters
  the connect path on the next iteration.

`Disconnect` is the "pause without process exit" path E15 drives
during a cutover. Serve shutdown uses ctx cancellation instead —
that is a full teardown, not a pause.

On the following `Reconnect` (or the natural end of the upgrade
window), the tail dials Slack, `EventTypeConnected` fires,
`observeEvent` calls the OnConnect hook, and gap repair runs against
the current HWMs — filling in exactly the messages, edits, and
deletes that landed during the upgrade window. E15 does not need to
signal gap repair separately; the tail's connect event is the trigger.

---

## 8. Design-decision index

| ID   | Decision                                                                                      | Rationale (short)                                                                                   |
| ---- | --------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- |
| D1   | Permalinks are BUILT from `<workspace>.slack.com/archives/<C>/p<ts>`; workspace URL from a cached `auth.test` probe. No `chat.getPermalink`. | Deterministic URL, zero per-message API cost, graceful empty-URL fallback on probe failure.         |
| D2   | Retention-truncated gap fetch is ACCEPTED with a warning log naming the channel and oldest ts.                                              | Slack-expired history cannot be recovered; failing would strand health red on a legitimate gap.     |
| D3 (amended) | Eligible channels = stored-HWM channels + no-HWM bot-visible channels; no-HWM channels get a bounded initial fetch (default `now − 30d` via `UnknownJoinResolver`, pluggable via `ChannelJoinResolver`), capped by D2. | Slack does not expose bot-join time; bounded window keeps first-touch scans finite.                 |
| D4   | Live events are BUFFERED during a repair pass and DRAINED in arrival order once the pass completes, under a mutex that also gates the `repairing` flag. | Prevents `ClassNew` (from reconciler) racing a live `ClassEdit` on the same external ID.            |
| D5   | The ingester exposes `TailConnected`, `GapRepairComplete`, and their `&&` composite — nothing more. E14 owns aggregation and rendering. | Signals-only keeps E13 stable; E14 builds whatever operator surface it wants without re-touching E13. |
