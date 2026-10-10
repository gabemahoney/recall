# Ingester architecture

Scope: how a data source plugs into `recall`. Two kinds of source
exist:

- **Connector instances.** Every operator-configured source is a
  connector instance. This document covers the source-agnostic
  connector contract (§1.1 to §1.4), the identifiers and persisted
  state instances use (§1b, §1c), the generic core cycle that drives
  every connector the same way (§1d), how posters, names and
  memberships are recorded (§1e), the JSONL connector's format mapping
  and its reading and error semantics (§1f), connector item metadata
  and thread keys (§1g), how instances and their cycle settings are
  configured (§1h), how the runner recovers from refused credentials,
  shows rate limits and records request counts (§1d), how configured
  instances decide a state
  directory's deployment mode and when message reads and annotate are
  refused ([read-path-visibility.md §2a](read-path-visibility.md#2a-deployment-modes-the-latch-and-the-refusal-order)), how serve runs every enabled instance and how their
  health decides the ingest path in status (§1j), the Slack
  connector's access, Web API client, pacing, conversation listing,
  channel history, backfill and thread tracking, the trailing rescan,
  posters, attribution, membership and mention rendering, and the
  connectors'
  base-URL override (§1k), and connector ingest
  during an upgrade window (§7.1).
- **The legacy Slack paths.** The Slack Socket Mode tail, its
  gap-repair companion and the slackdump cold-start backfill keep the
  store in sync with a Slack workspace across process restarts,
  network drops, and edits and deletes that land while the tail is
  offline (§1.5, §2 to §6, §7.2). They are not connectors, do not use
  the connector core, and are unchanged by it. Their sections are
  labelled legacy.

Audience: a reader who has NOT read the SRD and needs to explain, out
loud:

- for connectors: the four outputs a connector reports and why it
  reports only the present; the cycle order and why it is that order;
  what the backfill budget bounds; why re-delivering a message is
  harmless; how a connector edit is detected and why the optional
  render step never turns a rename into one; how a connector whose
  source never states a delete gets one applied, and which stored items
  such a delete can reach; what each error class
  means and how far a failure reaches; what thread key a message gets
  and why a root stored before its replies is re-keyed without being
  edited; where `connectors.yaml` lives and when it is read, how its
  cycle settings constrain each other and why instance names are
  permanent; what makes a connector deployment, what sets the latch
  and when, what removing `connectors.yaml` does, and what `query` or
  `annotate` returns in a connector deployment or under a config
  error; which instances serve runs and what happens when one fails
  or panics; what status shows for each instance's health and when
  connector health makes the ingest path not operational; what happens
  after the source refuses an instance's credentials and how it
  recovers without a restart; when an instance shows `rate_limited`;
  how requests are counted and who sees the counts; what
  connector ingest does during an upgrade window;
  for the JSONL connector, where a
  cycle resumes reading, why a restart or a rewritten file never
  duplicates an item, and what a malformed line stops; and, for the
  Slack connector, where its token comes from and who it belongs to,
  why it polls, how fast it may call each method and what a 429 does,
  which conversations it lists, how it backfills a channel and follows
  its threads, what each later cycle emits and why it never
  re-delivers a fetched message, which part of the thread horizon it
  re-reads every cycle and which once per rescan period, and within
  what bound a late reply becomes findable, which replies it does not
  track (the horizon gap) and why, how the trailing rescan detects an edit or a
  delete inside its window, when each is reflected, why older ones
  never are and what the rescan does to the fetched count and the
  request counts, where poster names come from and what a full
  poster refresh costs, who authors a bot's message or one with no
  author, how membership is read, how a mention is rendered and when
  it is rendered again, and how a test points a served instance at a
  fake;
- for the legacy tail: (a) when gap repair fires, (b) how a downtime
  edit is detected, and (c) how a downtime delete is detected.

If you cannot answer those after reading this document, the document
has failed.

Operator setup (env vars, tokens, app manifests) is not repeated here.
Two Slack apps exist, each with its own manifest:

- the legacy Socket Mode tail's app,
  [slack-app-manifest.yml](../../slack-app-manifest.yml), set up in
  the operator setup guide's
  [legacy appendix](../operator/setup.md#appendix-legacy-socket-mode-tail-not-needed-for-new-installs)
  (not needed for new installs);
- the Slack connector's recall-owned internal app,
  [slack-connector-app-manifest.yml](../../slack-connector-app-manifest.yml),
  set up in
  [Operator setup §3f](../operator/setup.md#3f-the-slack-connector)
  ([The connector app](#the-connector-app)).

---

## 1. The ingest contract

`recall` has one ingest seam, the package
[`internal/ingest`](../../internal/ingest/ingest.go). Sources enter it
in one of two shapes. Connectors are **pulled**: they implement the
`ingest.Connector` interface and the generic cycle runner calls them
(§1.1 to §1.4). The legacy Slack paths **push**: they implement
`ingest.Ingester` and emit events into a sink (§1.5). Both shapes end
at the same `core.IngestSink`, and neither knows the store exists
(§1.6).

### 1.1 The connector contract

The contract is `ingest.Connector` in
[`internal/ingest/connector.go`](../../internal/ingest/connector.go).
A connector does not run itself. The cycle runner in
`internal/connector` (§1d) calls it once per cycle, from one goroutine
at a time. A connector never sees the store, the sink or the clock,
and keeps no history. Its methods, in the order a cycle calls them:

| Method          | What it returns                                                                                                                                                                 | A failure affects        |
| --------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------ |
| `StartCycle`    | Nothing. It prepares the cycle, for example by re-reading the source.                                                                                                           | the instance             |
| `Conversations` | A conversation descriptor for every conversation the connector currently includes.                                                                                              | the instance             |
| `Membership`    | The membership report of one included conversation. A read that fails part-way returns the partial report together with its error: the rows are applied and the snapshot attempt is recorded as failed with the error's class, leaving the last successful snapshot time and its completeness unchanged. The zero report with an error means nothing was read, and nothing is applied ([Membership](#membership)); a conversation kept listed though a part-way read did not reach it gets this. | that conversation        |
| `Posters`       | Poster reports for a `PosterRequest`. A full refresh sets `All` and lists in `IDs` every poster `recall` already knows for the instance, so a connector that cannot or should not list its whole source can still refresh the known posters; one that can list everything may ignore `IDs`. Otherwise `IDs` lists exactly the posters wanted. Posters it cannot report, for example because the source says the poster does not exist, are omitted. A connector that could not get an answer about a poster at all (the source unavailable or rate limited, the credentials refused) returns that error instead: the runner then applies none of the reports, and the refresh is not counted as done, so it is retried next cycle ([Errors and isolation](#errors-and-isolation)). Reports come in the order the connector observed them. A connector whose source recorded several successive states of one poster since it last reported it (a rename and a rename back, say) may report that poster once per state, in the recorded order; the last report is the current state. | the instance             |
| `Fetch`         | One page of messages for one conversation, read from an opaque cursor (an empty cursor means the start of its history). A `FetchResult` holds the messages in source order, the cursor after them, and `CaughtUp`, which says there is nothing more to fetch right now. | that conversation        |
| `EndCycle`      | Nothing. A failure here reports an instance-wide problem found during the cycle that did not stop it, for example a malformed record after which nothing more was served. This is the error recorded as the instance's health, for example `malformed_source` with the detail `line 12`. | the instance             |
| `ExternalID`    | The item external ID composed from a conversation ID and a message ID ([Connector external IDs](#connector-external-ids)).                                                      | that conversation        |

A source that fails part-way through a read, such as a file with a
malformed record in the middle, keeps the records before the failure.
Its connector does not fail `StartCycle`, which would apply nothing
that cycle. It serves what it read before the failure from each
method, returns the failure with each partial membership report, and
returns it again from `EndCycle`, which makes it the instance's
health. A connector that re-read its source from the start and failed
before a conversation it listed in the previous cycle keeps listing
that conversation, so the failure alone never stops it being
included; that conversation's `Membership` returns the zero report
with the failure and its `Fetch` returns the failure. The rules are in
the "A read that fails part-way" section of
the `ingest.Connector` comment in
[`connector.go`](../../internal/ingest/connector.go).

**Changed posters (optional).** A connector whose source says which
posters changed, such as a file that restates poster records or a
source that sends profile-change events, may also implement
`ingest.PosterChangeReporter`. Its one method, `ChangedPosters`,
returns the native IDs of the posters whose state changed since the
connector last reported them through `Posters`. The runner calls it
once per cycle, after `Membership` and only when the cycle's poster
refresh is not a full one, and adds the IDs to that refresh's
request ([The cycle](#the-cycle)). It cannot fail, and a connector
forgets a change once `Posters` has reported it. Without it, a changed
poster that `recall` has not otherwise observed is refreshed only at
the next full refresh.

**Thread state (optional).** A connector that fetches a thread's
replies only when the thread has moved since recall last fetched it
may implement `ingest.ThreadTracker`. The runner calls its one method,
`UseThreadState`, once when it is built, handing it core's read-only
`ingest.ThreadState`: the per-root marks (`ingest.ThreadMark`, the
latest reply fetched in each thread) of a conversation's roots in a
time range. The connector never writes marks. It returns new ones with
a page in `FetchResult.ThreadMarks`, and may set
`FetchResult.PruneThreadsBefore` to drop the thread state of roots
older than a time; the runner records both with the page's cursor
([Cursors and catch-up](#cursors-and-catch-up)). The marks record what
recall fetched, not the source's history, so the connector still
keeps none.

**Presence reports (optional).** A source that never states a delete
(a polling source learns of one only by the message's absence) can
still have its deletes applied. A connector that has just read a
range of one conversation completely may attach an
`ingest.PresenceReport` for it to the page, in `FetchResult.Presence`.
A report says which messages are in the range now:

- **A range is top level or one thread's.** A top-level range
  (`ThreadRootID` empty) covers the conversation's messages within
  `[From, To]`, both bounds included, that reply to no other message:
  roots in, replies out. A thread range (`ThreadRootID` set) covers
  that root's replies within `[From, To]`, the root itself out. A
  thread the source no longer has is reported with no present ID.
- **The present set omits skipped messages.** `Present` lists the
  native IDs of every message of the range the connector would emit.
  A message it skips is left out, so its stored item, if any, is
  deleted. An ID outside the range, or of the other kind, protects
  nothing and harms nothing.
- **Only a range read whole, at the bounds asked for.** The page that
  carries a report has read every message of its range, and `From` and
  `To` are the bounds the connector asked its source for, never the
  time the report is applied. A connector that read a range over
  several pages reports it with the page that completes it, or splits
  it into ranges each read whole.
- **Core decides the deletes, with window discipline.** Core deletes
  every stored item of the instance, the conversation and the range's
  kind that lies inside the range and is not named, through the
  message path's delete; an item outside the range is never a
  candidate ([Presence-derived deletes](#presence-derived-deletes)).
  The connector never sees the store and keeps no history: it reports
  the present, as every output does (§1.3).

A connector whose source states its deletes, or that never re-reads a
range, sets none. The rules are in the `PresenceReport` comment in
[`connector.go`](../../internal/ingest/connector.go).

**Selection view (optional).** A connector that decides which
conversations to include from `recall`'s own membership data may
implement `ingest.ConversationSelector`. Each cycle, once `StartCycle`
has succeeded, the runner builds an `ingest.SelectionView` and calls
the one method, `UseSelectionView`, then `Conversations`
([The cycle](#the-cycle)). The view carries:

- `At` and `MaxAge`: the core clock's time it was judged at and the
  deployment's `membership_max_age` it was judged under;
- `Conversations`: every conversation of the instance, included or
  not, that has at least one fresh current member, as
  `ingest.SelectionConversation` values (native ID and members) in
  ascending ID order;
- for each member, an `ingest.SelectionMember`: the native poster ID
  and the poster's stored bot flag (`IsBot`, `FlagUnknown` when no
  poster report has set it).

"Fresh current member" is the read path's own predicate
([The visible set](read-path-visibility.md#the-visible-set)): core
builds the view through `store.InstanceFreshMembers`, which shares
one statement with `store.FreshCurrentMemberships`, so a connector's
selection and a caller's visible set can never judge freshness
differently. The view is built before the cycle's membership refresh,
so it reflects the snapshots of earlier cycles; on an instance's first
cycle over a fresh state it is empty. The connector reads it and never
writes it, and it is replaced at the next call. It is handed over by
core, rather than read by the connector, because no connector code may
import the store (§1.6). A connector without it is never handed a view,
and the runner builds none for it.

**Render step (optional).** A connector whose searchable text is
derived from the raw text with the source's help, for example by
replacing references to posters with their current names, may
implement `ingest.MessageRenderer`. The runner hands it to core when
it is built (`core.WithRenderer`), and core, not the connector,
decides when its one method, `RenderMessage`, runs:

- **Only where a store write follows.** Core calls it for a new or
  edit message only after the ingest gate has admitted the message,
  and only when the message is new to `recall` or its raw-text hash
  differs from the stored one. An unchanged re-delivery, an edit or
  delete of a message `recall` does not hold, and a delete never reach
  it.
- **The hash stays on the raw text.** Edits are decided on `Text`
  alone ([Connector edit detection](#connector-edit-detection)), so a
  change only the render step would see, such as a referenced poster's
  rename, is never an edit and never re-renders a stored message. A
  message is rendered again only when its raw text changes.
- **Its text replaces the default.** The rendered text is stored, and
  sent as an edit's new text, through the same path as `SearchText`.
  An empty result keeps the default: `SearchText`, else `Text`.
- **An error stores nothing.** Core returns the error as is, and the
  runner treats it as a failure of the message's conversation
  ([Errors and isolation](#errors-and-isolation)): the cursor does not
  move, so the page is fetched and the message rendered again in a
  later cycle.

For a connector without it, such as the JSONL connector, core stores
`SearchText`, else `Text`.

**Runner hooks (optional).** Five more optional interfaces let a
connector tell the runner about its source without failing a cycle.
All five are source-neutral: they name no source, and the runner treats
every connector that implements them the same way
([Authentication failures](#authentication-failures),
[Rate limits](#rate-limits), [Request accounting](#request-accounting)).
A connector without them behaves as described for each.

| Interface                  | Method                | When the runner calls it                                                      | What it is for |
| -------------------------- | --------------------- | ----------------------------------------------------------------------------- | -------------- |
| `ingest.Reauthenticator`   | `Reauthenticate(ctx)` | Instead of a cycle, at most once per auth retry interval, after a call failed with `auth`. | Obtain the credentials afresh and check them with the source. A failure is an `*ingest.Error` (`auth` when the credentials are missing or refused) whose detail never carries a credential. Without it, a full cycle is the retry, at the same pace. |
| `ingest.RateLimitObserver` | `ObserveRateLimits(report)` | Once, when the runner is built.                                         | The connector calls `report` each time the source asks it to slow down, before it waits out the source's retry instruction itself, so health shows the limit while it waits. Without it, only a call that fails with `rate_limited` tells the runner. |
| `ingest.ConditionReporter` | `CycleCondition()`    | Once per cycle, after `EndCycle`.                                             | A condition worth showing in health that is not a failure of the cycle, for example a configured conversation the source reports unavailable while every other one was read. Its detail never names a conversation. Without it, health shows only failures and progress. |
| `ingest.ListExclusionReporter` | `ListExcluded()` | Once per cycle, after `EndCycle`, only in a cycle whose `Conversations` succeeded and whose listing core recorded. | The native poster IDs of the partners an operator-configured list left out of that listing, each of whose conversation would otherwise have been included (the list warning). It cannot fail. Core replaces the instance's stored warning with them in the cycle's health; a cycle that did not list, or whose listing failed, keeps the stored one. The IDs never reach health detail or a log line. Without it, no warning is recorded. |
| `ingest.RequestCounter`    | `TakeRequestCounts()` | At the end of every cycle, whatever its outcome, and once when the runner's loop stops. | The requests sent since the last call, as `ingest.RequestCount` values (method, UTC minute, count), then forgotten. It cannot fail. A count names no conversation. Without it, nothing is counted. |

`EndCycle` keeps its meaning: a failure from it is instance-wide. A
condition is reported through `CycleCondition` instead, so it never
stops the cycle counting as successful.

### 1.2 The four outputs

A connector reports four kinds of fact. The required and optional
fields are listed here; the type comments in
[`connector.go`](../../internal/ingest/connector.go) are the
reference.

**Messages** (`ingest.Message`). Each has a kind: `MessageNew`,
`MessageEdit` or `MessageDelete`.

- A new message is the message as it is now. It requires the
  conversation's native ID, the message's stable native ID, the
  author's native ID (exactly one author), the time it was posted, and
  `Text`, the raw source text. `Text` may be empty only when the
  source text is. Optional fields are `SearchText`, the searchable text
  `recall` stores (empty means `Text`; a connector with a render step
  has the step's text stored instead, §1.1); `SourceRef`, a source reference
  such as a link; `ThreadRootID`, the native ID of the root it replies
  to, or its own ID for a root ([Thread keys](#thread-keys)); `MentionIDs`, the native IDs of the posters it mentions; and
  `AuthorName`, the author's current name as the connector knows it
  when it emits the message.
- An edit carries the conversation ID, the message ID and the new raw
  text, and optionally new searchable text and mentions. No other field
  is read.
- A delete carries only the conversation ID and the message ID.

**Poster reports** (`ingest.PosterReport`). The native ID is required.
The name is optional: empty, or only whitespace, means unknown. An
unknown name is never accrued and leaves the current name as it was.
`IsBot` and `Gone` are tri-state `ingest.Flag` values: `FlagUnknown`
(the zero value, meaning the connector does not report the flag),
`FlagFalse` or `FlagTrue`. An unknown flag keeps the stored value.
Poster reports are the only source of a poster's current name (§1e).

**Conversation descriptors** (`ingest.Conversation`). The native ID
and the kind are required. The kind is one of the four
`ingest.ConversationKind` values: `public_channel`, `private_channel`,
`dm` or `group_dm`. The name is optional; empty keeps the last known
name. The list `Conversations` returns is the instance's **included
set**. A conversation the connector stops listing keeps its stored
rows but is no longer included, and messages and membership reports
for it are refused. Listed again, it is included again and resumes
from its stored cursor; the full rule is in
[Selection and deselection](#selection-and-deselection).

**Membership reports** (`ingest.MembershipReport`), one per included
conversation. A report holds the current members, a `Complete` flag,
and, when it is incomplete, `NonMembers`, the posters the connector
confirms are not members.

- When the report is **complete**, anyone not listed is not a member.
- When it is **incomplete**, the listed posters are members, the
  confirmed non-members are not, and anyone else is unknown.

How each case is recorded is in [Membership](#membership).

### 1.3 Report the present; recall keeps history

Every output describes what is true now. No contract type has a field
for name history, membership history or change timestamps. `recall`
records when it observed each fact. Names accrue with first-seen and
last-seen times and sequence numbers, and a member who leaves keeps
its row with the current flag false (§1e).

Why:

- **History rules are written once.** Rename handling (A→B→A),
  same-second ordering, leavers and flag defaults live in core and are
  tested once. Every source gets the same behaviour, and a new
  connector cannot get them subtly wrong.
- **Connectors stay small and stateless.** Most sources expose only
  their present state: a current display name, a current member list.
  A connector that tried to reconstruct history would have to invent
  it, or keep state of its own that could drift from `recall`'s.
- **The limits are honest and uniform.** `recall` knows only what it
  observed. The consequences are stated once, in
  [Honest limits](#honest-limits).

### 1.4 Error classes

A connector reports a failure as an `*ingest.Error` carrying one class
from the closed `ingest.ErrorClass` set in
[`connector_errors.go`](../../internal/ingest/connector_errors.go).
Any other error, and an `*ingest.Error` with a class outside the set,
counts as `internal` (`ingest.ClassOf`). Health, ingest state and
membership snapshots store the class string.

| Class                      | Meaning                                                                                                                    |
| -------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| `auth`                     | The source refused the connector's credentials.                                                                            |
| `rate_limited`             | The source asked the connector to slow down. `RetryAfter` carries the source's retry instruction, if it gave one.           |
| `conversation_unavailable` | One conversation cannot be read, for example because it was archived or access to it was removed.                          |
| `source_unavailable`       | The source as a whole cannot be read, for example a missing file or an unreachable service.                                |
| `malformed_source`         | The source returned data the connector or core refuses. `Line` carries a 1-based line number where the source has lines.   |
| `internal`                 | Anything else, including a failure inside `recall` and any error that is not an `*ingest.Error`.                           |

Core raises `malformed_source` itself for a message, poster report,
membership report or conversation list that lacks a required field,
carries an invalid ID or repeats a conversation ID. Its detail text is
fixed and never echoes the rejected value.

Health records the class with a short detail (`HealthDetail`: the
line, the retry hint and the error's `Detail`). The detail is shown to
operators, so it must never carry message-derived data such as message
text or names. The text of an error that is not an `*ingest.Error` is
never used as a detail, because it may carry source data.

How far each failure reaches is in
[Errors and isolation](#errors-and-isolation).

### 1.5 The push seam (legacy Slack paths)

The legacy Slack ingester and the `testingester` test source
implement `ingest.Ingester` in
[`ingest.go`](../../internal/ingest/ingest.go). Its single `Run`
method receives an `ingest.Sink`. The ingester produces `ingest.Event`
values and calls `Sink.Emit` once per event. Legacy gap repair and
cold-start backfill emit into the same `Sink`. The sink, `core.IngestSink`
in `internal/core`, performs all store effects: the canonical item
write, the FTS write, and the pending-work enqueue for propagation.

An `Event` is one of three kinds, and exactly one of the three inner
pointers is populated:

| Kind             | Payload   | Sink behavior                                                                        |
| ---------------- | --------- | ------------------------------------------------------------------------------------ |
| `KindNewItem`    | `NewItem` | Insert items row + FTS row + chunk/embed pending work in one transaction.            |
| `KindEdit`       | `Edit`    | Enqueue an edit-propagate pending row. No in-place mutation, no re-chunk, no re-embed. |
| `KindDelete`     | `Delete`  | Enqueue a delete-propagate pending row. No in-place removal.                         |

Edits and deletes are **enqueue-only** at ingest time by architectural
decision, on this path and on the connector path alike: propagation's
input contract is that queue. Ingestion ends at the sink.

### 1.6 Why no connector code imports the store

`internal/ingest`, every package beneath it (every connector package,
the legacy Slack packages included), and the cycle runner
`internal/connector` and every package beneath it import nothing from
`internal/store`. `TestIngester_StructuralNoStoreImport` in
[`internal/ingest/ingester_test.go`](../../internal/ingest/ingester_test.go)
enforces this. It walks every production package under both roots,
so a new connector package is covered without editing the test. It
parses files ignoring build constraints, so a store import behind a
build tag is still caught. It fails if the walk covers fewer packages
than it should, so it cannot pass vacuously.

Why: all persistence lives behind core. Adding a source means
implementing `ingest.Connector` and configuring an instance. Query,
filter, propagation and index-maintenance code never change when a
new source lands, because they all live behind core. The legacy Slack
tail obeys the same rule by taking a `StoredItemsLister` interface for
its reconciler (see §4). The store-touching adapter that satisfies it
lives in [`internal/serve/slackgap.go`](../../internal/serve/slackgap.go),
where importing `internal/store` is allowed.

The runner has two more structural rules:

- **It reads no file and no environment variable.**
  `TestConnector_StructuralNoFileNoEnv`, in the same test file,
  forbids its production code every import through which Go reaches
  files, directories, environment variables or other processes, and
  `recall`'s own `internal/config`. Its settings are passed in by its
  caller.
- **No CLI or MCP binding may import it.** `internal/connector` is in
  `audit.DefaultBindingForbidden`
  ([`testkit/audit/importcheck.go`](../../testkit/audit/importcheck.go)).
  The runner is background ingest wired at the composition root; a
  binding that imported it could drive connector cycles from a request
  path.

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
3. Applies tier-1 heuristics to partition the uncovered suffix of the
   batch into confident spans and unresolved boundaries. Three signals
   decide a confident boundary between two adjacent items (see
   `decideBoundary` in `chunk.go`): a time gap, a participant change
   after a monologue, and a **thread wall**. The thread wall fires when
   the two items disagree on their thread: one is in a thread and the
   other is not, or the threads differ. A connector item's thread is
   its thread key ([Thread keys](#thread-keys)); a legacy item's is its
   Slack `thread_ts`. A pair
   of one connector item and one legacy item always walls; such a pair
   cannot share a (source, scope), so this only keeps the outcome
   deterministic.
4. Confident spans of two or more items become **chunk rows**
   (`store.WriteChunk`), which record `chunk_text`, `ts_start`, `ts_end`,
   constituent item IDs, and a chunk embedding (produced by the same
   embedder sidecar the embed worker uses). Tier-1 splits at each
   unresolved boundary, so each side becomes its own chunk when it holds
   two or more items; only a one-item side stays a singleton. Before any
   chunk is written, unresolved boundaries are sent in order to the
   optional tier-2 LLM `Resolver` (E8), at most four (and 1,800
   bytes of rendered items) per request: a
   no-split verdict merges the two spans and a split verdict keeps them
   apart. Without a Resolver, the split stands. A rejected Resolver
   request is bisected, and a span whose chunk text the embedder rejects
   is halved where it can be
   ([Failures and retries](#failures-and-retries)); any other error
   sends the row to retry, which keeps the verdicts already given and
   the spans already written.
5. Marks the `pending_chunk` row complete or sends it back to retry.
   Only a row whose payload does not decode is marked `failed`
   ([Failures and retries](#failures-and-retries)).

The worker has the embed worker's shape: the same `Start` / `Stop` /
`Drain` lifecycle, an in-memory exponential backoff per row, and the same
`RequeueInProgress` backstop on restart. Its failure policy differs
([Failures and retries](#failures-and-retries)).

### Idempotency and serialization

Re-draining a row is idempotent. Step 3 skips items that a prior chunker
run already grouped (`ChunkCoveredItemIDs`), so no duplicate chunk row
appears, and a written chunk is never reopened to take in a later item.
Only dissolving a chunk (an edit, a delete, or a thread regroup,
[§1g](#thread-keys))
makes its items uncovered again, for the next derivation to regroup.
The covered-item read and the `WriteChunk` commit run in separate
transactions, so this holds only while derivations run one at a time.
The worker therefore serializes each whole derivation (covered read →
partition → Resolver → embed → write) behind one per-worker lock. That
lock is shared by the `Start` pool and any concurrent `Drain` / `DrainN` /
`ProcessOne` caller. Two rows that share a source+scope can't both see the
same items as uncovered. As a consequence, a pool size above one doesn't
parallelize chunk derivation (the default pool is one goroutine). The lock
is held for a whole attempt, Resolver requests included, so a long
uncovered backlog holds up every other conversation's derivation: on a
chunker in `cpu` mode, ~150 unresolved boundaries take ~38 requests, about 15
minutes (Tier-2 requests in
[Failures and retries](#failures-and-retries)). The lock covers one
worker instance only. Two processes chunking the same database isn't a
supported deployment.

### Failures and retries

The policy is in `internal/worker/retry.go`, whose header is its full
statement. The ChunkWorker shares it with the summary worker, which
drains `pending_summary` rows into chunk topic summaries. The embed
worker keeps its own policy: it fails a row only for a malformed
payload, retries every other failure in place without limit, and logs
nothing. Every failed attempt of a chunk or summary row is one of three
kinds:

- **A rejection.** The backend was reached and refused or garbled one
  request: an LLM or embedder HTTP 400, 413 or 422 (a prompt over the
  chunker's context, a chunk text over the embedder's limit); an
  embedder answer that does not decode or has the wrong vector count; a
  malformed or truncated LLM response; a Resolver answer whose verdicts
  do not match its boundaries. A row builds the same requests on every
  attempt, so a rejection of the row's own request repeats.
- **A malformed payload.** The row is marked `failed` at once.
- **Anything else**: a backend that is unreachable, times out or
  answers 5xx, any other 4xx (401, 403, 404 or 405 from a wrong URL or
  key, 408 or 429 when busy, TEI's 424), a cancelled context, a store
  error, an untyped error. These fail every row alike until the sidecar
  or its configuration is fixed, so they are retried without limit and
  never halve a batch, split a span or count against a row.

**The health breaker.** A backend that refuses every request (a context
too small for any prompt, the wrong model, an endpoint that answers
garbage) rejects every row the same way, and must not fail or
permanently split the whole queue. So a rejection is the row's own only
when the backend answered another request of the same attempt, or
answers the probe: a re-send of the latest request it answered. Each
worker keeps one breaker per backend (the ChunkWorker one for the
chunker and one for the embedder, the summary worker one for the
chunker), in one of two states:

- **healthy**: the latest evidence is an answer. An attempt works
  around its rejections in full. Before it keeps a result that rests on
  them, it sends the probe if none of its requests was answered. A
  refused probe turns the breaker refusing, and the attempt keeps
  nothing for that backend and is retried.
- **refusing**: the latest probe was refused, or the backend has
  answered nothing since the worker started. A new worker starts here,
  with a trial due at once. An attempt stops at its first rejection, one
  request spent, and is retried, with nothing written or counted for
  that backend. One trial attempt per minute works around in full, as a
  healthy one does, so a backend that answers only small requests still
  proves healthy. Any answer turns the breaker healthy.

A summary worker probe whose chunk has since been dissolved or deleted,
or is now a singleton, sends nothing and counts as no probe: the
breaker turns refusing and the row is retried. A probe that fails any
other way (the backend unreachable) proves nothing and changes no
state; the attempt is retried.

| Failure | Tier-2 Resolver (chunk) | Embedder (chunk) | Summary |
|---------|-------------------------|------------------|---------|
| Rejection, the row's own | Request bisected; a single boundary still rejected stands as a split; the row completes | Span halved; a rejected span or piece of 2 or 3 items is given up; the row completes | Counts toward the row's cap of 3; the third marks it `failed` |
| Rejection, not confirmed (backend refusing, or the probe could not reach it) | Retried without limit; nothing written | Retried without limit; spans already written stay | Retried without limit; not counted |
| Anything else | Retried without limit | Retried without limit | Retried without limit |

**Tier-2 requests.** The ChunkWorker sends a job's unresolved boundaries
to the Resolver in order and recombines the verdicts in order. A request
takes the next boundaries while they fit both caps: at most four
(`boundaryBatchMax`) and at most 1,800 bytes of rendered items, both
items of each boundary with timestamp and author (`boundaryBatchBytes`).
It always takes at least one, so the job advances. The caps keep each
request inside the LLM client's 90 s timeout on the slowest documented
chunker, `chunker.device_mode` `cpu` (~34 prompt tokens/s), whatever the
text. Its tokenizer takes ~0.4 tokens a byte of prose but makes every
digit a token, so IDs,
hashes and log lines "approach 1 token a byte (measured: 0.93 for random
digits, 0.82 for hex)": four such boundaries would take ~3,600 prompt
tokens, ~105 s. Under the byte cap a request takes at most ~2,060 prompt
tokens, ~61 s, plus at most 160 output tokens, ~8 s, which leaves room
to wait behind a summary request for the chunker's one slot unless both
are near their maximum. Ordinary chat still fits four boundaries a
request. A timeout is an outage, not a rejection, so a request too slow
for the chunker would fail every attempt. The response budget is
32 + 32·n tokens for n boundaries, so a runaway decode ends quickly, as
a truncated response, which is a rejection. A request that fails other
than by a rejection ends the attempt, but the verdicts the chunker
already gave are kept in memory and reused by the next attempt that
meets the same boundaries, between the same items with the same texts
(an edited item's boundaries are asked again), so a timeout costs one
request. A
completed row drops any verdicts still carried for its conversation, so
a healthy run leaves none. That memory holds at most 1024 verdicts
(`maxRememberedRuns`; it is emptied when a failed attempt's verdicts
would overflow it) and is lost on restart.

**Tier-2 bisection.** A rejected request is halved and each half
resolved in its own request, recursively; a prompt over the chunker's
context fits once the batch is small enough. A single boundary that is
still rejected stands as a split, the no-Resolver outcome, so search
stays correct: the spans on its two sides stay apart. A rejected request
of n boundaries costs at most 2n−1 requests (seven for four), and an
attempt sends the chunker at most one probe.

**Embedder halving.** A span whose chunk text the embedder rejects is
halved into two pieces of at least two items each, in order, and each
piece is written the same way, recursively. A rejected span or piece of
two or three items, too small to halve, is given up: its items get no
chunk, and stay searchable through the item-side retrieval path
([Relationship to the query path](#relationship-to-the-query-path)).
The row's other spans are written either way.

**Remembered splits and pieces.** When a row completes, its given-up
pieces are remembered, and so is every boundary standing as a split
with one item alone on each side, whether the chunker answered split,
refused it even alone, or a failed attempt's carried verdict was split:
those two items get no chunk and stay uncovered, so every later row of
the conversation derives the boundary again. Later rows re-send neither:
a remembered boundary stands as a split without a request, and a
given-up piece's items are left out of every later span, as if covered.
A split with two or more items on a side, and a merge verdict, need no
memory: a written chunk covers a side, so the boundary is never derived
again. Each remembered boundary and piece is keyed by its items' texts
as well as their IDs (`runKey`), because an edit rewrites an item's
text in place under the same ID: an edited item's boundaries are new
ones, asked about again by whichever row meets them first, and a
given-up piece is forgotten by the first row that finds one of its
items edited or deleted, so its items are tried again. The memory is
in-process and lost on restart, and holds at most
65,536 boundaries and 65,536 pieces (`maxRunSetMembers`, the oldest
forgotten first; "~20 MB of knownSplits and ~30 MB of givenUp" at
most). Every row of a conversation meets all of its remembered runs, so
one holding more than the cap would re-send runs on every row; 65,536
puts that out of any real conversation's reach. A forgotten one is sent
once more by the next row of its conversation, which remembers its split
again, or gives the piece up again if it is still refused.

**Summary rejection cap.** The cap is `DefaultMaxRejectedAttempts` (3).
Once a row's rejection is confirmed by the probe, its later rejections
count without another probe while the breaker stays healthy. The count
is kept in memory, so a restart allows a fresh 3. The summary worker
makes one request per row and has no workaround.

**Failed rows.** A `failed` row is never claimed again, not even after a
restart. A `failed` summary row leaves its chunk without a topic
summary; the chunk itself is still searchable. `recall status` does not
show failed rows; they appear only in the log and in `pending_work`.

**Retried rows step aside.** `ClaimPending` takes the oldest
`enqueued_at` first. Every retry goes through `store.RetryPendingLast`,
which sets the row's `enqueued_at` one second past the newest pending row
of its kind (never earlier than its own), so a few failing rows at the
head cannot keep younger rows and other conversations from being
claimed. `enqueued_at` is only a claim-order key: during a long outage
the moved values can run ahead of wall time. A chunk or summary claim
skips at most 256 rows still in backoff (the list becomes one SQL
variable per ID); a row left off the list sits behind every other
pending row anyway.

**A model upgrade is not a failure.** While one is in progress the
ChunkWorker claims nothing, so no chunker or embedder call is spent on
chunks the store would refuse. A write refused because an upgrade
entered or a flip committed during the attempt sends the row back
through `store.RetryPending`, keeping its place, with no backoff and no
log line, and the chunker's verdicts are carried to the next attempt.
The worker checks again at once: it holds while the upgrade is in
progress, or writes the row under the model a flip committed. The embed
worker does the same. Why, and what the store refuses, is in
[model-upgrade.md](model-upgrade.md#ordinary-vector-writes-during-the-window).

**Logging.** Both workers write lines to `recall serve`'s stderr,
prefixed `recall chunk worker: ` or `recall summary worker: `: each row
marked `failed`, each completed chunk row that worked around a
rejection (the bisected requests, the halved span and every piece given
up), and retries. Retry lines, those for a backend that appears to
refuse every request included, are rate-limited to one per minute per
worker; the next line of any kind reports how many were left out. The
line formats and what an operator does about them are in
[Chunk and summary worker log lines](../operator/setup.md#chunk-and-summary-worker-log-lines).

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
migrates forward with every row intact. Four later migrations add to
connector state in the same additive way:
[`011_thread_key_index.sql`](../../internal/store/migrations/011_thread_key_index.sql),
[`012_thread_state.sql`](../../internal/store/migrations/012_thread_state.sql),
[`013_connector_requests.sql`](../../internal/store/migrations/013_connector_requests.sql)
and
[`014_connector_list_exclusions.sql`](../../internal/store/migrations/014_connector_list_exclusions.sql)
(below). Migrations 009 and 010 belong to the read path
([read-path-visibility.md](read-path-visibility.md)).
[`015_topics.sql`](../../internal/store/migrations/015_topics.sql)
holds the Topic store, which is not connector state. Its header
documents the Topic schema, its indexes and the constraints it
deliberately leaves unenforced.
[`016_topic_query_log.sql`](../../internal/store/migrations/016_topic_query_log.sql)
adds `topic_query_log`, the Topic query-log companion table, which is
not connector state either. It is one new table, at most one row per
`query_log` row; `query_log` itself is unchanged. Its header documents
the table and the constraints it deliberately leaves unenforced.
`internal/store/schema_test.go` pins this. It also pins the SHA-256
digests of 015 and 016
(`TestSchema_Migrations015And016MatchPinnedDigests`), so neither is
ever edited: a later schema need, such as an index a Topic access path
lacks, takes a new forward migration with the next free number.
`TestSchema_MigrationVersionsUniqueAndContiguous` fails if the embedded
migration versions repeat or skip a number. The expected query plan of
each Topic access path is asserted by the case table of
`TestTopicPlan_AccessPaths` in `internal/store/schema_plan_test.go`,
which is the access-path table of record. Each migration's header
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
  records the attempt and leaves memberships unchanged, unless the
  read failed part-way and returned a partial report: its rows are
  applied, and the attempt is still recorded as failed with the last
  successful snapshot kept. After an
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

### The thread-key index (011)

- **`items_by_thread_key`**: a partial index on items by (source,
  scope, thread key), where the thread key is read from the item's
  metadata ([Thread keys](#thread-keys)). It serves the two lookups by
  thread key, so neither reads a whole conversation.
- **Only rows with a key.** The index covers only items whose metadata
  is valid JSON and carries a thread key. Legacy and unthreaded items
  add no entries, and an item whose metadata is not JSON is never
  passed to the JSON function, so its insert still succeeds.
- **Why derived, not a column.** The key stays derived from the one
  stored metadata value, so the insert and the late-root re-key need
  no second write that could drift from it.
- **The application's rule.** SQLite uses such an index only when a
  statement spells the same expression and guard. The store's lookups
  by thread key keep them verbatim, and a store test pins both to the
  index.

### Per-root thread state (012)

- **`connector_thread_state`**: one row per (conversation, thread
  root) inside the connector's thread-reply horizon, holding the root's
  time and the root's mark: the latest reply recall has fetched in
  that thread, which may be a reply the connector skips, or the latest
  reply the source reports for a thread whose replies up to it no
  longer exist. Rows are
  source-neutral (native message IDs of one conversation, compared
  only by time). The reply time is kept to the nanosecond because
  several replies can share one second.
- **Why it exists.** A connector that polls threads fetches a thread's
  replies only when the source says the thread moved past what recall
  fetched, and that must survive a restart. The Slack connector's use
  is in [Thread state: the mark](#thread-state-the-mark).
- **Application-enforced rules.** A mark only moves forward. It is
  written only by the runner, with a page's cursor and in one
  transaction, after every message of the page is stored, so it never
  passes a reply recall could store and has not. Rows exist only for
  roots inside the horizon: the rows of older roots are pruned, which
  removes thread state only, never an item.

Connectors reach thread state only through the contract
(`ingest.ThreadState`, §1.1), never the store (§1.6).

### Request counts and the rate-limited mark (013)

- **`connector_request_counts`**: one row per (instance, method,
  minute) in which the instance sent at least one request with that
  method, holding the number sent. The minute is the start of a UTC
  minute, so the schema refuses a time that is not a whole minute, an
  empty instance or method, and a count below 1. The method is whatever
  the connector names a request kind (for a web API, the method
  called). No column names a conversation: requests are never counted
  per conversation.
- **`connector_rate_limits`**: one row per instance while it is being
  rate limited, holding when the current limit was first recorded. No
  row means not limited. It is a table of its own, not a column added
  to `connector_health`, so 008's table is unchanged and the migration
  stays re-runnable over its own objects.
- **Why durable.** Status reads both on every call, so `recall status`
  and `recall_status` agree, including while serve is down, and the
  counts survive a restart.
- **Application-enforced rules.** A count only grows: the one write
  path adds a flush's counts to the stored row, never replaces or
  lowers it. The same write prunes, in the same transaction, the
  instance's rows older than the 60-minute window, so a table holds
  about 61 rows per method per instance; rows older than the window
  that remain between flushes (serve stopped) are ignored by readers. A
  `connector_rate_limits` row is written only with the instance's
  health, in the same transaction: inserted at the first rate limit a
  cycle meets, kept while cycles keep meeting one, deleted at the end of
  a cycle that meets none. An existing row is never replaced, so it
  keeps the start of the current limit. Every object is created
  `IF NOT EXISTS`, so re-running the migration leaves the same schema
  and rows.

### The list warning (014)

- **`connector_list_exclusions`**: one row per (instance, poster ID)
  for each partner the instance's last recorded listing left out only
  because an operator-configured list does not name it, though its
  conversation would otherwise be included (for the Slack connector,
  the bots `dm_bots_only` leaves out, §1k). No row means no warning;
  the count is the row count. The schema refuses an empty instance and
  a poster ID that is not `<instance>:<native>`.
- **A table of its own.** As with 013's rate-limited mark, it is not a
  column of `connector_health`, so 008's table is unchanged and the
  migration stays re-runnable over its own objects.
- **No foreign key to `posters`.** A left-out partner's conversation
  was never included, so it is usually not a poster recall knows, and
  recording the warning creates no poster, conversation or membership
  record.
- **Why durable.** Status reads it with the instance's health on every
  call, so both surfaces agree, including while serve is down, and the
  warning survives a restart until the first cycle that lists.
- **Application-enforced rules.** Rows are written only with the
  instance's health, in the same transaction, and only in a cycle whose
  listing succeeded: the write replaces every row of the instance with
  the cycle's set, and an empty set clears them. A cycle whose listing
  failed, or that did not list, keeps the rows. Core composes each
  poster ID (`ConnectorInstance.PosterID`); a native ID that composes
  none is dropped without being echoed, and the store rejects, again
  without echoing it, an ID that is not one of the instance's poster
  IDs.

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
- A thread-state row lives while its root is inside the horizon and
  is pruned after; deleting an item never removes one.
- A request-count row lives while its minute is inside the 60-minute
  window and is pruned by the instance's next flush after that; a
  rate-limit row lives from the first rate limit to the end of the
  first cycle that meets none.

---

## 1d. The generic connector core

Scheduling, backfill, per-conversation cursors, catch-up after
downtime, idempotent re-delivery, edit detection and per-instance
health live in core, never in a connector. Every connector is driven
the same way, whatever its source.

### What lives where

- **The cycle runner**,
  [`internal/connector`](../../internal/connector/runner.go). One
  `connector.Runner` per instance, built by `connector.NewRunner` from
  the connector core, the instance name, the connector and its
  `connector.Settings`: `BackfillBudget`, `PosterRefreshPeriod` and
  `MembershipMaxAge` (the selection view's maximum age; zero means
  `core.DefaultMembershipMaxAge`, 15 minutes).
  It owns the cycle order, the backfill budget, the choice of poster
  refresh, and failure isolation. `Runner.Run` runs cycles until its
  context ends, one every interval, measured start to start on the
  core clock; a cycle that overruns the interval is followed at once
  by the next. `connector.RunAll` runs every instance's loop
  concurrently, and `connector.CycleAll` runs one cycle of each in
  turn. The caller supplies the settings and the interval; the runner
  reads no configuration (§1.6).
- **The connector core**, `core.ConnectorCore` and its per-instance
  handle `core.ConnectorInstance` in `internal/core`
  (`connector.go`, `connector_messages.go`, `connector_posters.go`).
  Every store effect of a cycle goes through it: the message path, the
  poster and membership recorder, conversations and their included
  flag, ingest state and cursors, the posters observed since the last
  refresh, and health. So the runner needs no store access.
- **The clock.** `core.Clock` stamps every observation: name times,
  memberships, snapshots, ingest state and health. The runner measures
  its backfill budget, poster refresh period and loop interval, and
  core judges the selection view's freshness, on the same clock.
  Production uses `core.WallClock`; tests inject a clock with
  `core.WithConnectorClock`, which lets several observations share one
  second.
- **The connector** reads its source and reports the present (§1.3).
  Nothing else.

### The cycle

Each cycle of one instance does the following, in this order:

1. **Membership and posters.** `StartCycle`, then, for a connector
   with the selection view (§1.1), `UseSelectionView`, then
   `Conversations`; the listed conversations become the instance's
   included set
   ([Selection and deselection](#selection-and-deselection)). Then a
   membership refresh for every included conversation, in ascending
   ID order; a partial report that comes with an error is applied and
   its attempt recorded as failed ([Membership](#membership)). Then a
   poster refresh:
   - a **full** refresh on the first cycle after the process starts,
     and whenever `PosterRefreshPeriod` has elapsed since the last
     successful full refresh (a period of zero means every cycle). Its
     `PosterRequest` sets `All` and carries every poster ID `recall`
     knows for the instance, so a stateless connector can refresh the
     known posters without listing everyone;
   - otherwise, reports for only the **posters observed** since their
     last refresh (authors and mentions of messages stored or edited,
     and members that became current), together with the posters the
     connector reports changed, when it implements
     `ingest.PosterChangeReporter` (§1.1). The request lists them once
     each, in ascending order. When there are none, no request is
     made.

   The observed set lives in memory, which is why the first cycle
   after a start refreshes every poster. A failed refresh keeps the
   set, so the next cycle asks again.
2. **Polling.** Every included conversation whose backfill is
   complete is fetched from its stored cursor, page after page, until
   the connector reports `CaughtUp` or a page makes no progress.
3. **Backfill.** Conversations still backfilling are fetched one page
   each per round, round-robin in ascending ID order, until all have
   caught up or made no progress, or the backfill budget is spent. A
   conversation with no
   stored state starts at the beginning of its history (an empty
   cursor) and backfills until a page reports `CaughtUp`. It is then
   backfill-complete, and from the next cycle it is polled in step 2.
4. **End.** `EndCycle`, then the connector's cycle condition when it
   reports one (§1.1), then the instance's health is recorded, then the
   request counts ([Request accounting](#request-accounting)). The
   cycle in which the credentials are refused skips the rest of steps 1
   to 3 but still runs this step (`EndCycle` and the cycle condition
   too, unless `StartCycle` was the call refused); a later cycle that
   waits to retry authentication calls neither and records only the
   health and the counts
   ([Authentication failures](#authentication-failures)).

**No progress.** A page whose cursor equals the cursor it was fetched
from makes no progress, whatever it holds. Its messages are stored,
and that conversation is fetched no further this cycle, in polling and
in backfill alike. The next cycle fetches it again from the same
cursor. This keeps a connector that keeps returning the same position
from looping within one cycle.

Why this order:

- **Membership stays fresh while backfill runs.** Membership and
  poster refresh come first and run in every cycle, however much
  backfill remains, so a long history load never delays them. Their
  freshness depends only on the cycle interval, never on the source
  kind or the backfill state.
- **Live conversations stay live.** Polling runs before backfill, so
  conversations that have caught up keep receiving new messages while
  a large history loads elsewhere. Backfill gets what remains of the
  cycle, within its bound.

### Selection and deselection

The `included` flag (§1c) is the latest successful listing, exactly.
`ConnectorInstance.SyncConversations` records every listed
conversation as included and clears the flag on every other
conversation of the instance (`store.SyncIncludedConversations`).
This is generic: a channel removed from an allowlist and a DM that
stops meeting a connector's selection rules are deselected the same
way, by not being listed.

- **A deselected conversation is not read.** It gets no membership
  refresh, no poll and no backfill, and it has no status row
  ([Status rows are durable state](#status-rows-are-durable-state)).
- **Nothing is deleted.** Its items, posters and names, membership
  rows, snapshot state, cursor and per-root thread state all stay.
- **Its items become admin-only once its membership is stale.** Its
  last successful snapshot is no longer refreshed, so it ages past
  `membership_max_age`, and from then on the read-path rule for stale
  membership applies
  ([Admin-only](read-path-visibility.md#admin-only)). Until then its
  members still see its items. It also leaves the selection view once
  stale (§1.1).
- **A failed listing changes nothing.** When `Conversations` fails,
  or the selection view cannot be built, the cycle fails instance-wide
  before the sync, and no conversation's included flag changes
  ([Errors and isolation](#errors-and-isolation)).
- **Listing it again resumes it.** A relisted conversation is
  included again and is fetched from its stored cursor, so nothing is
  fetched twice and no item is duplicated. A conversation that was
  never listed leaves no record.

### The backfill budget

`BackfillBudget` bounds the clock time of step 3, measured on the core
clock from the start of that step. Before each backfill page the
runner checks the time spent, and once it has reached the budget no
further backfill page starts this cycle. A page already in flight is
fetched and stored to the end, so a cycle can overrun the budget by up
to one page. A budget of zero means no backfill page starts. The
budget bounds step 3 only. Membership, poster refresh and polling are
never cut short by it.

### Cursors and catch-up

Each conversation has one durable, opaque cursor in
`conversation_ingest_state` (§1c), stored verbatim and never
interpreted by `recall`. After a page, core stores its cursor
(`ConnectorInstance.RecordPageProgress`) only once every message in the
page is stored, and marks backfill complete when the page reports
`CaughtUp`. The page's thread marks and thread-state pruning (§1.1)
are recorded in the same transaction, so a mark never moves without
its replies stored. The page's presence reports (§1.1) are applied
after its messages are stored and before its cursor is recorded. A
failed page, or one the ingest gate refuses, leaves the cursor and
every mark where they were, and the page is fetched again next cycle;
a report applied with a page whose cursor was then not recorded is
applied again with the page, and deletes nothing more.

After any outage, whether of serve, a sidecar, or an upgrade window,
the next cycles resume from the stored cursors and ingest everything
missed. A page that was partly stored before a crash is fetched again,
and idempotent re-delivery makes that harmless.

**Backfill and polling share one path.** Both call the same `Fetch`
with the same cursor, and both store through the same message path.
The only difference is whether the conversation's backfill is
complete, which decides the step that fetches it and whether the
budget applies.

### The message path

Every connector message goes through `ConnectorInstance.ApplyMessage`,
which emits it through `core.IngestSink`, the sink the legacy push
seam uses. The sink's ingest gate is checked before any store read or
write (§7.1). An item is identified by (source, external ID), where
the source is the instance name and the external ID comes from the
connector's `ExternalID`. The outcomes (`core.MessageOutcome`):

| Message        | Stored state                         | Effect                                                                                                                                                                                                               | Outcome     |
| -------------- | ------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------- |
| new            | not held                             | In one transaction: a new item (items row with its source-neutral metadata, FTS row, chunk and embed pending work), any thread regroup or late-root re-key ([§1g](#thread-keys)), its `connector_items` row with the raw-text hash and the author name at ingest, posters for the author and mentions, the author-name accrual, and the conversation's fetched count + 1. | `created`   |
| new or edit    | held, same raw-text hash             | Nothing, and no error: an idempotent re-delivery.                                                                                                                                                                    | `unchanged` |
| new or edit    | held, different raw-text hash        | One edit-propagate row, with the new hash stored in the same transaction.                                                                                                                                           | `edited`    |
| delete         | held                                 | One delete-propagate row and the fetched count − 1.                                                                                                                                                                  | `deleted`   |
| delete         | held, delete already recorded        | Nothing. A delete is counted once.                                                                                                                                                                                   | `unchanged` |
| edit or delete | not held                             | Nothing: `recall` never held the message, or its item is already deleted.                                                                                                                                            | `ignored`   |

- **Idempotent re-delivery.** Re-delivering a message whose (source,
  external ID) already exists creates no second item and returns no
  error. That is what makes durable cursors safe: re-fetching a page
  after a crash, or a source that can only re-read a window, never
  duplicates anything.
- **A deleted message leaves no trace.** Delete propagation removes
  the item and its `connector_items` row; there is no tombstone. A
  message re-delivered after its item was deleted is therefore new
  again, exactly once.
- **The author name at ingest is recorded only on creation.** A later
  edit or re-delivery never changes it.
- **Only included conversations.** A message for a conversation that
  is unknown or not included is refused (`core.ErrConversationNotIncluded`)
  and nothing is recorded, no poster included.

### Connector edit detection

Connector edits are decided on the **raw source text**. Core hashes a
message's `Text` with `core.RawTextHash` (SHA-256, hex-encoded) and
compares it with the hash stored in the item's `connector_items` row
(§1c). Only when the hashes differ is the searchable text replaced,
through an edit-propagate row exactly like any other edit. The new
hash is stored in the same transaction as that enqueue, so
re-delivering the edited text before propagation runs enqueues nothing
more. This applies to a `MessageNew` that re-delivers a held message
just as it does to a `MessageEdit`, so a connector that can only
re-read the present still has its edits detected.

Why the raw text and not the searchable text: the searchable text is
derived by the connector, and that derivation can change when the
message has not. The raw text changes only when the message does.

The optional render step (§1.1) follows the same rule. It runs only
for a message that is new or whose raw-text hash differed, after the
gate has admitted it and before the transaction; the stored hash is
always the raw text's. A rename of a poster the message mentions
therefore never creates an edit, an edit-propagate row or a
re-render, and a later raw-text change renders the message again
with the source's state at that time.

Why the hash is persisted: the comparison runs on every re-delivery,
and `recall` stores only the searchable text, not the raw text, so the
raw text's hash must be kept. The legacy gap-repair path compares
hashes computed on the fly instead; see
[§4.5](#45-edit-detection--hash-based-reconciliation-legacy-gap-repair-no-persisted-hash).

### Presence-derived deletes

The runner hands each presence report of a stored page (§1.1) to
`ConnectorInstance.ApplyPresence`
([`internal/core/connector_presence.go`](../../internal/core/connector_presence.go)),
after every message of the page is stored and before its cursor is
recorded. The decision is generic: core knows only the range, the
conversation, the thread key each item was stored with
([Thread keys](#thread-keys)) and the instance's external-ID
composition, and has no source-specific code.

- **Candidates are inside the range only.** A candidate is a connector
  item of the instance and the report's conversation (never a legacy
  item) whose stored time lies inside `[From, To]`. For a top-level
  report it is an item that is no reply (no thread key, or its own
  message ID as thread key); for a thread report, an item whose
  thread key is the report's root, other than the root. Items in other
  conversations or instances, outside the range, or under another
  root are never touched, however the report was built.
- **Whole seconds.** Item times are stored at whole seconds, so an item
  counts as inside only when its whole second is. An item whose second
  straddles a bound is left alone, never deleted. A connector whose
  source times are finer starts `From` on a whole second and ends `To`
  one nanosecond before one, so no message of the range is left out.
- **The absent are deleted through the message path.** A candidate the
  report does not name is deleted exactly like a `MessageDelete`
  ([The message path](#the-message-path)): one delete-propagate row
  and the conversation's fetched count − 1, in one transaction, and
  nothing when a delete is already recorded for the item. A repeated
  report therefore changes nothing. The runner counts the deletes in
  the cycle report (`PresenceDeleted`).
- **Gated like a message.** A report is a message emission: core
  checks the ingest gate before it reads anything and again before
  each delete (§7.1). A refused report deletes nothing more; each
  delete already recorded is complete, and the connector reports the
  range again later.
- **Refused like a message.** A report with an invalid conversation,
  root or present ID, a missing bound or `From` after `To` is
  `malformed_source` and deletes nothing; a report for a conversation
  that is not included is refused (`core.ErrConversationNotIncluded`).
  A failed report fails its page as a message does
  ([Errors and isolation](#errors-and-isolation)).

The candidates are read through a read-only store query
(`store.ConnectorItemsInRange`); there is no schema of its own.

### Errors and isolation

A failure in one conversation never stops other conversations, and a
failure in one instance never reaches another: each instance has its
own runner, and `RunAll` runs them independently. Serve does not use
`RunAll`: it runs each instance in its own recovered loop (§1j).

| Failure                                                                    | What is recorded                                                                                                                         | Effect on the cycle                                                   |
| -------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| Any call failing with `auth`, instance-wide or one conversation's          | The instance's health, `auth` with the connector's detail. A failed membership snapshot for every included conversation not yet refreshed this cycle, with membership rows unchanged. | The cycle stops: no further membership, poster refresh, polling or backfill. Later cycles wait to retry ([Authentication failures](#authentication-failures)). |
| `StartCycle`, building the selection view (`internal`), or `Conversations` (including an invalid conversation list) | The instance's health. A failed membership snapshot for every stored included conversation, with membership rows unchanged. No included flag changes. | The cycle stops. `EndCycle` still runs after a selection view or `Conversations` failure. |
| The poster refresh (`Posters`, applying its reports, or listing the known posters for a full refresh) | The instance's health, set to the failure's class. None of the refresh's reports is applied. The observed-poster set is kept for the next cycle, and a failed full refresh is not counted, so a full refresh runs again next cycle. | The rest of the cycle runs; the cycle is not successful.              |
| `EndCycle`                                                                 | The instance's health, with the error's detail (for example `line 12`).                                                                  | Work already done stands; the cycle is not successful.                |
| A cycle condition (`CycleCondition`, §1.1)                                 | The instance's health state, the condition's class and detail, unless an instance-wide failure or `backfilling` outranks it (under `backfilling` its detail is still recorded). | None: the cycle is still successful.                                  |
| `Membership` with no report, or an invalid membership report               | That conversation's snapshot: a failed attempt with its class. Membership rows unchanged.                                                | Other conversations continue.                                         |
| `Membership` with a partial report                                         | The report's rows, as for a successful report. That conversation's snapshot: a failed attempt with its class; the last successful snapshot time and completeness unchanged. | Other conversations continue.                                         |
| `Fetch`, an invalid message, a render-step error, a failed presence report, or a store failure while storing a page | That conversation's last error class in its ingest state. The cursor does not move.                                                      | That conversation is skipped for the rest of the cycle; others continue. |

A message or presence report whose conversation ID differs from the
conversation being fetched is `malformed_source`.

**Health.** Each instance has one health row (`connector_health`,
§1c). Its state is the first that applies, in this order:

1. the class of the cycle's instance-wide failure, with its detail (an
   `auth` failure replaces any earlier one, because it is why the cycle
   stopped; otherwise the first);
2. `backfilling`, while any included conversation is still
   backfilling (SR-14.3: while any of an instance's conversations is
   backfilling, the instance reports `backfilling`);
3. the class of the connector's cycle condition, with its detail;
4. `rate_limited`, when the cycle met a rate limit
   ([Rate limits](#rate-limits));
5. `ok`.

Under `backfilling`, the cycle condition's detail is still recorded as
the health detail, so the condition is kept, and it becomes the state
in the first cycle in which no conversation is backfilling. Status
shows the state, so it shows the condition only from that cycle on.
The rate-limited flag is recorded beside the state
(`connector_rate_limits`, §1c), so a limit stays visible under a state
that outranks it. A cycle whose listing succeeded and was recorded
also replaces the list warning (`connector_list_exclusions`, §1c) with
what the connector's `ListExclusionReporter` (§1.1) reports, whatever
the state, clearing it when nothing is left out; every other cycle
keeps it. A cycle with no instance-wide failure, a condition
included, is a successful cycle and stamps the last successful cycle; a
successful full poster refresh stamps its own time. An ingest-gate
refusal is not an error class and does not change health (§7.1). How
status reads health, and when it makes the ingest path not
operational, is in §1j.

### Authentication failures

When the source refuses an instance's credentials, the instance stops
working its source and retries on its own; nobody restarts anything.
The rules live in the runner (`connector.AuthRetryInterval`, 5
minutes, on the core clock), so every connector gets them.

- **The failing cycle stops.** Any call that fails with `auth`, whether
  instance-wide or one conversation's, becomes the cycle's
  instance-wide failure. The cycle does no further membership, poster
  refresh, polling or backfill, but it still calls `EndCycle` and the
  cycle condition (unless `StartCycle` was the call refused), so the
  stop applies from the next cycle. Health is `auth` with the
  connector's detail, which names where the credentials come from and
  never a value.
- **While it waits, no cycle method is called.** Until 5 minutes have
  passed since the last attempt, each cycle calls none of the
  connector's cycle methods. It records a failed membership snapshot
  attempt for every included conversation (with the class of the
  failure it waits on; rows unchanged), records the same health again,
  and records the request counts. None of these cycles is successful.
- **At most one retry per 5 minutes.** Once 5 minutes have passed, the
  cycle retries: through `Reauthenticate` when the connector implements
  it (§1.1), else by running a full cycle. A retry that succeeds runs
  the cycle at once, in the same cycle, from the stored cursors and
  thread marks, so nothing is missed and nothing duplicated. A retry
  that fails waits another 5 minutes, and health shows that attempt's
  class and detail. A failure that is not `auth`, such as an
  unreachable source, keeps the same pace and shows its own class.
- **A restart retries at once.** A fresh runner does not carry the
  wait, so its first cycle is a full one.
- **Data stays queryable.** Nothing stored is touched: items, posters
  and conversation rows stay as they were.
- **Membership ages out.** Every waiting cycle records a failed
  snapshot attempt, so no snapshot succeeds. Once the last successful
  snapshot is older than `membership_max_age`, the instance's
  conversations become admin-only for message reads
  ([read-path-visibility.md, Admin-only](read-path-visibility.md#admin-only)),
  and they return to their members at the first successful snapshot
  after recovery.
- **The ingest path is not operational** while the instance is in
  `auth` ([The ingest-path rules](#the-ingest-path-rules)). A retry
  that fails with another class shows that class instead, and the
  ingest path then reads not operational through the 5-minute
  staleness rule.

### Rate limits

A source that asks the connector to slow down is waited out, shown,
and never allowed to skip data.

- **The connector honours the retry instruction.** A connector that
  implements `ingest.RateLimitObserver` waits out the source's retry
  instruction itself and retries the call; the runner does not wait.
- **Shown at once.** The first rate limit a cycle meets writes health
  immediately (`ConnectorInstance.MarkRateLimited`): the rate-limited
  flag is set, a state of `ok` (or no health yet) becomes
  `rate_limited` with the limit's detail, and any other state is kept
  with its detail. The last successful cycle is unchanged. So status
  shows the limit while the connector waits, not only when the cycle
  ends. If that write fails, the cycle's later reports try again until
  one succeeds; a cycle writes this mark successfully at most once.
- **What marks the instance.** A report through the observer, or any
  call that fails with class `rate_limited`, instance-wide or one
  conversation's (`Membership`, `Fetch`, or storing its messages). One
  conversation's `rate_limited` failure marks the instance at once,
  through the same mid-cycle write, and also stays that conversation's
  error class: a source limits the instance, and request counts are
  never per conversation (SR-5.2).
- **Kept and cleared by cycles.** A cycle that met a rate limit records
  the flag with its health, and `rate_limited` as its state when
  nothing outranks it ([Errors and isolation](#errors-and-isolation)).
  The first cycle that meets none clears the flag.
- **No cursor moves past data not fetched.** A page that fails is not
  recorded, so its cursor and thread marks stay where they were and the
  page is fetched again ([Cursors and catch-up](#cursors-and-catch-up)).
- **Not an ingest-path failure by itself.** `rate_limited` never makes
  the ingest path not operational. A wait long enough that no cycle
  succeeds within 5 minutes does, through the staleness rule
  ([The ingest-path rules](#the-ingest-path-rules)).

### Request accounting

A connector that implements `ingest.RequestCounter` has its requests
recorded durably, per instance and per method, never per conversation
(§1c, migration 013).

- **When.** The runner takes the counts at the end of every cycle,
  whatever its outcome, the cycles that wait to retry authentication
  included, and once more when its loop stops. A write after the loop's
  context has ended (shutdown) runs on a detached context bounded to 5
  seconds.
- **What is written.** Counts with a blank method, no minute or a count
  below 1 are dropped before the write, with one log line per runner
  that echoes no value, so they never hold back valid ones. Only a
  failed store write keeps counts: the runner holds them and adds them
  to the next write, dropping held minutes that have left the window
  meanwhile.
- **The window.** The current UTC minute and the 59 before it. The
  60-minute figure is the sum of a method's minutes in the window; the
  busiest minute is the largest single minute among them. Both are
  computed when status reads them, on the status call's clock, so they
  age without a write. A minute is the one the connector sent the
  request in, on the connector's clock.
- **What the figures lag.** Counts are written at the end of a cycle,
  so in the middle of a cycle the recorded figures do not yet include
  the requests that cycle has sent. Counts not yet written when a loop
  panics are lost; serve restarts the loop with a fresh
  runner (§1j). Recorded counts survive a restart.
- **Who sees them.** Admin only, in status (§1j).

---

## 1e. Posters, names and membership

These are the invariants for poster, name and membership recording.
The recorder is in
[`internal/core/connector_posters.go`](../../internal/core/connector_posters.go)
and the message path; name writes are in
[`internal/store/posters.go`](../../internal/store/posters.go). None
of it is gated by the ingest gate (§7.1). The schema and lifetimes are
in §1c.

### Creation

- A poster exists for every native ID seen as a poster report, a
  message author, a conversation member or a mention. Authors,
  members and mentions count only from conversations the connector
  includes: core refuses messages and membership reports for any other
  conversation, so they create nothing.
- Confirmed non-members in a membership report create no poster.
- A new poster has no current name and unknown flags until a poster
  report says otherwise.
- The poster's ID is composed from the instance name and the native ID
  ([Poster IDs and conversation references](#poster-ids-and-conversation-references)).

### Name accrual

- Every non-empty name from a poster report, and every non-empty
  author name at ingest, **accrues** to its poster.
- Names are accrued in the compare form `namenorm.Compare`: trimmed
  and Unicode NFC, with case kept. `Alice` and `alice` are two
  entries. Each entry also stores its lookup form, `namenorm.Lookup`
  (§1c). A name that is empty after normalization is unknown and never
  accrues.
- [`internal/namenorm`](../../internal/namenorm/namenorm.go) is the
  one name normalization implementation. The store applies both forms on
  every name write, and name lookup applies `Lookup` to queries. A
  second implementation would let stored rows and queries drift apart.
  How lookup forms are matched is in
  [name-matching.md](name-matching.md).
- A name already known to the poster is not duplicated. Only its
  last-seen time and sequence number move forward.
- An author name accrues when the message's item is created. A
  re-delivery or an edit of the message does not accrue it again.

### Observation times and order

- Name times are `recall`'s observation times, read from the core
  clock (§1d) and stored in UTC unix seconds. They are never the
  source's times.
- Every name observation takes the next value of the durable
  `observation_sequence` (§1c), in the same transaction as the name
  write. All ordering by first-seen or last-seen uses sequence
  numbers, so observations within the same second order correctly and
  a restart never reuses a number.
- A batch of poster reports is applied in one transaction, in the
  connector's report order, each report taking the next sequence
  number. So within one cycle, observations follow the connector's
  report order. A batch that reports one poster several times is
  applied report by report, so every name it carries accrues and the
  last report sets the current name.

### The current name

- **Only a poster report sets the current name.** The current name is
  the name in the poster's most recent poster report that carried a
  name. A report with an empty name leaves it as it was.
- **An author name never sets or changes the current name.** It
  accrues as a name entry and nothing more, so backfilling old messages
  can never flip a poster's current name to an old one.
- **A poster with no poster report has no current name**, even when it
  has names accrued from messages it authored.

### Renames: A→B→A

Poster reports naming a poster A, then B, then A again leave exactly
two name entries, A and B. A is current, and A's last-seen sequence
number is later than B's. This holds even when all three reports fall
within one second, because order comes from sequence numbers, not
times.

### Flags

- The bot flag and the gone flag take the latest reported value. A
  report with `FlagUnknown` keeps the stored value, so each flag stays
  unknown until something reports it.
- Where a rule needs a value, an unknown bot flag counts as not a bot
  and an unknown gone flag counts as not gone (`EffectiveIsBot` and
  `EffectiveGone` on `core.Poster`).

### Identity

- Each poster has exactly one linked source identity: its own poster
  ID.
- Posters are never merged by name, and any number of posters may
  share a name. Nothing in recording looks a poster up by name, and a
  name never produces, changes or selects a poster ID.
- Item authors, memberships and name entries all reference the
  poster ID, never a name, so a rename changes only the poster's name
  entries and current name.

### Membership

`ConnectorInstance.ApplyMembership` applies one successful report for
an included conversation, in one transaction:

- **Listed members are current.** A new member gets a row with its
  first-seen and last-seen times, and its poster is created if absent.
  A known member's last-seen time moves forward.
- **Every other row of that conversation is not current**, whether
  the report is complete or incomplete. After a complete report the
  unlisted posters are non-members. After an incomplete report they are
  non-members if confirmed absent and unknown otherwise, and an unknown
  poster is never stored as current. A current row therefore always
  means "listed by the most recent report applied", whether that report
  came from a successful snapshot or a partial one.
- **The snapshot records a successful attempt**, with its time and
  the report's completeness.

Joins and leaves are the current flag flipping between snapshots. A
leaver keeps its row with the current flag false, and a member who
rejoins becomes current again on the same row. Rows are never
deleted. Members that became current join the observed-poster set, so
the next poster refresh reports them.

**A failed read with no report leaves rows unchanged.** When
`Membership` fails with the zero report, its report is invalid, or the
cycle fails at `StartCycle`, at building the selection view or at
`Conversations`, the conversation's
membership rows are not touched. The snapshot records a failed attempt
with its time and error class, and the time of the last successful
snapshot does not advance. Stale membership therefore shows as stale
and is never cleared by a failure.

**A read that fails part-way applies what it read.** When `Membership`
returns a non-zero report together with an error, the report holds
what was read before the failure.
`ConnectorInstance.ApplyPartialMembership` applies its rows exactly as
for a successful report and, in the same transaction, records the
snapshot attempt as failed with the error's class. The last successful
snapshot time and its completeness do not change, so the snapshot
still shows the read as failed. A partial view in which nobody is a
member is reported as complete with no members, because the zero
report means "no report".

### Honest limits

These follow from the present-only rule (§1.3), and engineering
changes must keep them true rather than paper over them:

- **`recall` knows a past name only if it observed that name while it
  was in use.** A name adopted and dropped between two observations is
  never accrued.
- **Name times are `recall`'s observation times, not the source's.**
  A name's first-seen time is when `recall` first saw it, not when the
  poster adopted it.
- **The author name recorded at ingest is the name the connector knew
  when it emitted the message.** For a backfilled message that is the
  name at backfill time, not the name in use when the message was
  posted.

---

## 1f. The JSONL connector

The JSONL connector, package
[`internal/ingest/jsonl`](../../internal/ingest/jsonl/connector.go),
is a real connector over one file in JSONL connector format v1. It
implements the full contract (§1.1) and `ingest.PosterChangeReporter`,
and like every connector it imports nothing from the store (§1.6).
`jsonl.New` builds one over a file path; `jsonl.WithPageSize` sets the
most records one `Fetch` page holds (500 by default). This section is
the canonical statement of how the format maps onto the contract and
of the connector's reading and error semantics. Configuring an
instance is operator documentation
([`connectors.yaml` and the JSONL format](../operator/setup.md#3a-connectorsyaml-and-the-jsonl-format))
and is not repeated here.

Format v1 is not the testingester and seed-corpus format
([`testingester/format.go`](../../internal/ingest/testingester/format.go)).
The two share only JSON Lines framing, and the connector refuses a
testingester corpus ([Errors](#jsonl-errors)).

### The format

- **Lines.** UTF-8 text, one JSON object per line, with LF or CRLF
  line endings. Blank lines are skipped but still counted, so every
  line number is the 1-based physical line. There are no comment
  lines.
- **Header.** The first non-blank line is
  `{"kind":"header","format":"recall-jsonl","version":1}`, with exactly
  those three fields. Every later line is one record whose `kind` is
  one of the five below.
- **Strict parsing.** A field the record's kind does not define, an
  unknown kind, a second header, a missing required field, a value of
  the wrong JSON type, a `ts` that is not RFC 3339, an unknown
  `conversation_kind` and an invalid ID are all malformed. A JSON
  `null` counts as absent. Every ID follows the native-ID rule of §1b
  (non-empty, no whitespace, control or invisible format characters),
  and conversation and message IDs also follow the `:` rule below.
- **Declared conversations.** A `message`, `edit` or `delete` naming a
  conversation that no earlier `conversation` record declared is
  malformed. An author, mention or member with no `poster` record is
  not: core creates the poster from the message or the membership
  report (§1e).

| Kind           | Fields                                                                                                                              | Feeds in the contract                                                                                                                                        |
| -------------- | ----------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `poster`       | `id`; optional `name`, `is_bot`, `gone`                                                                                             | A poster report.                                                                                                                                             |
| `conversation` | `id`, `members` (the full current set); optional `name`; `conversation_kind`, required on the conversation's first record           | The conversation descriptor, and that conversation's membership report.                                                                                      |
| `message`      | `conversation`, `id`, `author`, `ts`, `text`; optional `thread_root`, `mentions`, `author_name`                                     | A new message: `ts` is its posted time, `text` its raw text, `thread_root` the `id` of the root it replies to (its thread key, [§1g](#thread-keys)), `mentions` the mentioned posters' native IDs. |
| `edit`         | `conversation`, `id`, `text`                                                                                                        | An edit carrying the new raw text. Core decides whether it changes anything ([Connector edit detection](#connector-edit-detection)).                         |
| `delete`       | `conversation`, `id`                                                                                                                | A delete.                                                                                                                                                    |

`conversation_kind` is one of the four `ingest.ConversationKind`
values (§1.2). Repeated IDs in `members` or `mentions` count once.

### The `:` rule

Conversation IDs and message IDs never contain `:`: the `id` of a
`conversation`, `message`, `edit` or `delete` record, the
`conversation` field of a `message`, `edit` or `delete`, and
`thread_root`. A record in which one does is
malformed.

Why: a JSONL item's external ID is `<conversation-id>:<message-id>`,
composed by `ident.ExternalID`
([Connector external IDs](#connector-external-ids)). With `:` absent
from both parts, the composition splits only one way, so two different
(conversation, message) pairs can never produce the same external ID
and be merged into one item. Poster IDs need no such rule: a poster ID
is `<instance>:<native-id>` and splits at its first `:` (§1b), so a
poster's native ID may contain `:`.

### Restated state

The file reports the present by restating it (§1.3):

- **Posters.** A later `poster` record for the same `id` changes only
  the fields it carries; every field it omits keeps its last value. An
  empty or whitespace-only `name` counts as omitted. A flag that no
  record has stated is unknown.
- **Conversations.** A later `conversation` record's `members` replaces
  the whole set, so JSONL membership is always complete: every
  membership report is complete, and anyone not listed is not a member
  ([Membership](#membership)). `name` (when omitted or empty) and
  `conversation_kind` (when omitted) keep their values.
- **No timestamps.** `poster` and `conversation` records carry none;
  the times recorded are `recall`'s observation times (§1e).
- **Included set.** Every declared conversation is included, listed in
  declaration order.
- **Poster reports.** Each `poster` record read while the connector
  runs queues one poster report of the poster's state after that
  record. `ChangedPosters` names the queued posters and `Posters`
  reports them in file order, so a rename and a rename back read in
  one cycle accrue both names in order and leave the first name current
  (§1e). A rebuild (below) queues one report
  per poster, of its current state, instead. A poster with no `poster`
  record is never in a poster report, so it has no current name.

### Author name at ingest

A message's author name at ingest is its `author_name` when that is
non-empty. Otherwise it is the author's current name from the `poster`
records before the message in the file, or no name when there is none.
The name depends only on the message's place in the file, never on
when it is read, so a rebuild or a re-read resolves the same name. Like
every author name, it accrues but never sets the current name (§1e).

### Reading

- **Resumes from a position.** The connector keeps, in memory, a view
  of the file read so far: the posters, the declared conversations with
  their members, and an index of every `message`, `edit` and `delete`
  record. A position is a byte offset at a line boundary together with
  a fingerprint of the content before it: a hash of the file's first
  4 KiB and of the 256 bytes just before the offset. Each cycle's
  `StartCycle` reads from the in-memory position to the end of the
  file, so it parses only the records appended since the last cycle.
- **A line still being written waits.** A final line without its
  newline is read only when it already holds a complete JSON value;
  otherwise it is left for the next cycle.
- **Every successful read is a fresh snapshot.** A cycle that reads the
  file without failure reports every declared conversation's complete
  current membership, whether or not records were appended, so each
  such cycle is a fresh, successful membership snapshot for every
  conversation.
- **Cursors.** Each conversation's durable cursor (§1d) is a position:
  the end of the last record of that conversation delivered, or the end
  of the cycle's read. `Fetch` serves the conversation's records at or
  after its cursor, up to the end of the cycle's read, re-reading each
  from the file. A cursor whose fingerprint does not match the current
  file is served from the start of the file.
- **Restart.** The view lives in memory, so the first cycle after a
  start rebuilds the poster and membership view from the whole file.
  It re-emits no message: the stored cursors still match the file, and
  `Fetch` serves only records after them. That cycle is also a full
  poster refresh (§1d).
- **Shrink and replacement.** The file is re-read from the start, and
  the view rebuilt, when it is no longer the same file (another file
  renamed over the path), when it is shorter than the position, or when
  the fingerprint at the position no longer matches; the last check
  catches a rewrite in place that is not shorter. The conversations'
  cursors no longer match either, so their records are delivered again
  from the start. Idempotent re-delivery
  ([The message path](#the-message-path)) creates nothing for messages
  already held and detects changed text as an edit, so nothing is
  duplicated. A message the new file no longer holds stays stored, since
  only a `delete` record removes an item, and a conversation it no longer
  declares stops being included (§1.2).
- **Limit: a re-read replays history in file order.** Re-delivery from
  the start serves each message record, then its edits and deletes, in
  the order the file holds them. A message edited later is briefly
  re-delivered with its original text, then edited again; a message
  whose delete already took effect is briefly re-created, then deleted
  again. The end state is correct and nothing is duplicated, at the
  cost of extra chunk and embed work for those messages.
- **Limit.** A rewrite in place that keeps the file at least as long as
  the position and leaves both hashed regions unchanged is
  indistinguishable from an append: the connector reads on from its
  position.
- **A file that changes during a cycle.** A record that no longer reads
  as it was indexed fails that conversation's `Fetch` with
  `source_unavailable`; the next cycle detects the change and re-reads.

### JSONL errors

The classes are those of §1.4. Health details hold a line number and a
fixed reason text (the `Reason*` constants in
[`format.go`](../../internal/ingest/jsonl/format.go)), never a value
read from the file.

| Condition | Class and health detail | What is applied |
| --------- | ----------------------- | --------------- |
| The file is missing, unreadable or not a regular file. | `source_unavailable`, from `StartCycle`. | Nothing. Membership rows are unchanged and every included conversation's snapshot records a failed attempt, so membership goes stale exactly as during any source outage. The view is kept for the next readable cycle. |
| The file is empty or has no non-blank line. | `malformed_source`, detail `missing header`, from `StartCycle`. | Nothing from the file; the view is discarded. The cycle stops as for any `StartCycle` failure ([Errors and isolation](#errors-and-isolation)). |
| The first non-blank line is not a format v1 header: another format, a testingester corpus included. | `malformed_source`, detail `line N; unknown format`, from `StartCycle`. | As above. |
| The header names another version. | `malformed_source`, detail `line N; unsupported version`, from `StartCycle`. | As above. |
| A record after the header is malformed. | `malformed_source`, detail `line N; <reason>`, from `EndCycle`. | Every record before line N, nothing at or after it (below). |

**A malformed record stops ingest at its line.** It is a read that
fails part-way (§1.1):

- The records before the line are applied: their posters,
  conversations and membership changes, and, through `Fetch`, their
  messages, edits and deletes.
- Nothing at or after the line is applied. A conversation declared only
  after it is not newly included.
- Every `Membership` call returns its report together with the error,
  so the rows are applied but each conversation's snapshot attempt is
  recorded as an error and its last successful snapshot time does not
  advance ([Membership](#membership)).
- **Carried conversations.** When a re-read from the start (the file
  was replaced or rewritten) stops at a bad line, every conversation
  listed by the last cycle that read the file and not reached by the
  failed read stays listed, with its previous name and kind. It is
  carried: it stays included, its `Membership` returns no report with
  `malformed_source` (member rows unchanged, the snapshot attempt
  recorded as failed, the last successful snapshot time kept), and its
  `Fetch` returns the error (cursor and backfill unchanged). A carried
  conversation stays listed, so further failed reads keep carrying it,
  and a header failure in between, which lists nothing, does not lose
  it. Once the file is fixed, the next successful read lists only what
  the file declares.
- `EndCycle` returns the error, so the instance's health is
  `malformed_source` with the 1-based line and its reason.
- The position stays at the bad line, and every cycle reads it again.
  Once the file is fixed in place, the next cycle resumes from that
  line; once it is replaced, the next cycle re-reads it from the start.
  Either way nothing is duplicated.
- **Limit: a restart against a broken file.** The previous list lives
  in memory, so the first cycle after a start has none to carry. A
  previously included conversation declared after the bad line stops
  being included until the file is fixed. Its stored rows, items and
  membership are kept, and its membership snapshot goes stale until a
  successful read lists it again.

---

## 1g. Thread keys and item metadata

This section covers connector items only. Legacy Slack items keep their
existing metadata, including `thread_ts`, and none of the rules below
apply to them. The rules live in the file comments of
[`connector_messages.go`](../../internal/core/connector_messages.go)
(where a key is decided) and
[`thread_keys.go`](../../internal/store/thread_keys.go) (what a
re-key or regroup writes).

### Item metadata

When the message path (§1d) creates a connector item, it writes the
item's metadata once, with a fixed set of source-neutral keys: the
conversation's name and kind, the thread key, the mentioned poster IDs
and the author name at ingest. The key names, their values and how
`--filter` matches them are listed once, in
[Connector metadata keys](../reference/surfaces.md#connector-metadata-keys).
The names are defined in
[`internal/coretype/connector_metadata.go`](../../internal/coretype/connector_metadata.go)
and never collide with the legacy Slack keys.

- **Absent optional values are omitted**, never written as an empty
  string or an empty list.
- **The conversation kind is always written.** Its presence is what
  marks an item as a connector item, for the chunker's thread signal
  ([ChunkWorker](#1a-chunkworker--pending_chunk--chunks-table--query-path))
  and for the late-root re-key below.
- **Edits and re-deliveries do not rewrite metadata.** The only later
  metadata change is recording a late root's thread key.

Why source-neutral keys: later surfaces filter and display connector
items by conversation, thread and mention without knowing which kind
of source stored them, and the legacy Slack keys stay untouched.

### Thread keys

A thread key is a native message ID: the thread root's. A root's ID
is unique within its conversation, which is the item's (source,
scope), the only range the chunker compares keys in. At ingest:

- **A reply** (its `ThreadRootID` names another message) gets its
  root's message ID.
- **A root** gets its own ID. A message is a root when it reports its
  own ID as `ThreadRootID`, or when a stored item in the same (source,
  scope) already carries its ID as thread key, whatever the two
  timestamps.
- **A message that is neither** gets no key.

JSONL's `thread_root` is the `id` of the root a message replies to, so
it becomes the reply's thread key directly (§1f).

**Keys do not depend on arrival order.** A root and its replies may
arrive in either order, in one cycle or many, and end with the same
keys. Whichever of the root and its first stored reply arrives second
does the regrouping work, inside its own insert transaction:

- **Root stored after its replies.** The root is keyed with its own ID
  because a stored reply already carries it. Every chunk holding one of
  those replies is dissolved, and the root's own pending chunk work
  re-chunks them. The replies are otherwise untouched.
- **Root stored before its replies (a late root).** When a reply is
  stored and names a stored connector root that has no thread key yet,
  the root's key is recorded in its metadata, every chunk containing
  the root is dissolved (the chunk's FTS row, its chunk vectors and the
  chunk row, exactly as an edit dissolves a chunk), and one re-chunk is
  queued for the root.

**A regroup does not force the thread into one chunk.** The re-chunk
walks the uncovered items of the (source, scope) in time order and
compares neighbours, as for legacy `thread_ts` threads
([ChunkWorker](#1a-chunkworker--pending_chunk--chunks-table--query-path)).
The root and a reply share a chunk only when no uncovered item outside
their thread sits between them and no time-gap boundary separates them.
Otherwise the thread wall keeps them apart: for a root R, a channel
message Y, then a late reply A, R, Y and A land in separate chunks.

**A late-root re-key is not an edit.** The root's text, FTS row,
annotations, item embedding and connector data are unchanged, and no
edit-propagate or embed work is queued: the text did not change, so
nothing downstream of the text needs redoing. Only the chunk grouping,
which depends on the key, is recomputed.

**It runs once per thread.** Both regroupings ride the new message's
insert, so they run only for a message the ingest gate admitted and
only when an item is created. A re-delivered reply creates nothing and
re-keys nothing, and a root that already has a key is never re-keyed.

**A written chunk is not reopened by a later reply.** As for legacy
items, the chunker skips items already covered by a chunk
([Idempotency and serialization](#idempotency-and-serialization)). A
reply stored after its thread's chunk was written is keyed with the
root's ID but is chunked outside that chunk.

**Finding the replies of a root is one index search.** For every new
message that is not a reply, core asks whether a stored item of the
same (source, scope) already carries its ID as thread key, and a root
stored after its replies dissolves exactly those replies' chunks.
Migration 011 indexes connector items by (source, scope, thread key)
(§1c), so both lookups are one index search whatever the
conversation's size. Without it each lookup reads the metadata of
every item in the conversation, and a newest-first backfill, which
makes almost every message such a lookup, would cost time quadratic
in the conversation's size.

---

## 1h. Connector configuration

Connector instances and the settings of their cycle are configured in
`connectors.yaml`. Its field-by-field schema is written for operators,
in [`connectors.yaml` and the JSONL format](../operator/setup.md#3a-connectorsyaml-and-the-jsonl-format),
and is not repeated here. This section covers the invariants the
loader in [`internal/config`](../../internal/config/connectors.go)
enforces, and why.

### Where it lives and when it is read

- **One file, one path helper.** The file sits at the state-directory
  root, beside `model_config.yaml`. `config.ConnectorsConfigPath`
  is the only place its path is spelled, next to
  `config.ModelConfigPath`. The loader, error text and testkit all
  resolve it through that helper.
- **One loader.** `config.LoadConnectorsConfig` reads and validates
  the file and applies the name-permanence check below. Every caller
  uses it, so serve and the CLI cannot disagree about what is valid.
- **Read at start, not watched.** The loader serves a read-once
  design: serve reads the file when it starts, and a one-shot CLI
  command reads it on each invocation. Nothing watches it, so an edit
  reaches serve only after a restart.
- **An absent file is not an empty one.** No file means no instances
  and every default, unless the database already holds instance data.
  `ConnectorsConfig.Present` tells the two apart.

### The cycle settings

The three global settings map onto the core cycle (§1d):
`cycle_interval` is the runner's interval, measured start to start,
and `backfill_budget` and `poster_refresh_period` become the runner's
`connector.Settings`. The runner itself reads no configuration (§1.6).
`Settings.MembershipMaxAge` is not a `connectors.yaml` setting: its
caller passes the deployment's effective `membership_max_age` from
`visibility.yaml`, serve through `serve.WithConnectorMembershipMaxAge`
and the testkit harnesses the same way.

They constrain each other:

- **The budget is positive and below the cycle.** A budget at or above
  the interval would let backfill fill every cycle. When the budget is
  not set it defaults to half of the effective interval, so changing
  only the interval keeps the budget valid.
- **The cycle is at least 1s.** The floor keeps a mistyped interval
  from re-reading every source continuously.
- **The cycle is below the effective membership max age.**
  `cycle_interval` must be less than `membership_max_age` in
  `visibility.yaml` (15 minutes when it is unset); the rule, why it
  exists and its error are in
  [the cross-file rule](read-path-visibility.md#the-cross-file-rule).

The cross-value checks run only when every value is otherwise valid,
so they never judge a value that was itself rejected.

### Instance names are permanent

An instance's name is stored as the `source` of every item it ingests
and is the prefix of every poster ID and conversation reference it
creates (§1b). Renaming an instance would leave all of that data under
a name no configured instance owns. So once the database holds
instance data for a name, the file must keep an entry for it:

- a missing file while the database holds instance data is invalid;
- a file with no entry for an instance that holds instance data is
  invalid.

Retiring an instance means setting `enabled: false`, never removing or
renaming its entry, and the error says so.

**Instance data** is any connector item (found through
`connector_items` to the item's `source`), poster, or membership of
that instance. Only these connector-owned tables count, so legacy Slack
items never make a name permanent. The probe,
`core.InstanceDataStateDir` over `store.InstanceDataNames`, lists the
distinct item sources, skips every source that is not a valid instance
name (so the legacy `slack` source is never scanned), and checks each
remaining source for a connector item; every poster and membership
instance counts as found. It opens the existing database read-only,
never migrates it and never creates it.
Like any SQLite reader, a read-only open can leave empty `-wal`/`-shm`
companion files beside an existing database, so "nothing written"
means the database file's bytes and `user_version` are unchanged, not
the directory listing; no database is created where none existed.
A caller can therefore decide before anything is written. A missing
database, or one older than the connector tables, holds no instance
data.

**`slack` is reserved.** It is the `source` of legacy Slack items
(§2 onward). An instance named `slack` would share that source with
the legacy tail. The reserved-name rule is in `internal/ident` (§1b).
The kind `slack` (§1k) is a different thing: a `kind: slack` instance
still takes another name, such as `work`.

### Config errors never echo a value

A config error names the file, the kind of problem, and, where one
applies, the schema key (such as `instances[1].name`) and the 1-based
line. It never carries a value from the file: no configured value, no
key the operator typed, no YAML fragment and no parser message. The
only name it may carry is the instance named by a name-permanence
error, because that name comes from the database, not the file.

- **One problem per file.** A file with several problems reports one,
  chosen by the highest-precedence problem kind first, then the
  earliest position in the file (line, then column; a problem with no
  line sorts last). The name-permanence check runs last, on an
  otherwise valid file.
- **One formatter.** `config.FormatConnectorsConfigError` builds the
  text, so every surface that shows a config error shows the same
  words.

---

## 1i. Deployment modes, the latch and the refusal order

How configured instances, `visibility.yaml` and the enforcement latch
decide a state directory's deployment mode, and when message reads and
annotate are refused, is in
[read-path-visibility.md §2a](read-path-visibility.md#2a-deployment-modes-the-latch-and-the-refusal-order).

---

## 1j. Connectors in serve

`recall serve` runs the core cycle (§1d) for every enabled instance
and status reports each instance's health. The scheduler is in
[`internal/serve`](../../internal/serve/connectors.go); the health read
and the ingest-path rules are in
[`internal/availability`](../../internal/availability/aggregator.go).

### What serve runs

- **One loop per enabled instance**, from the configuration loaded at
  start (§1h, [read-path-visibility.md §2a](read-path-visibility.md#2a-deployment-modes-the-latch-and-the-refusal-order)). Each loop is the runner's own loop, with the
  configured `cycle_interval`, and with `backfill_budget`,
  `poster_refresh_period` and the effective `membership_max_age` as
  its settings. An edit to
  `connectors.yaml` reaches serve only after a restart.
- **Disabled instances** are configured: they count toward the mode
  ([read-path-visibility.md §2a](read-path-visibility.md#2a-deployment-modes-the-latch-and-the-refusal-order)) but are never run and never shown in health.
- **Connectors coexist with the legacy tail.** A directory may have
  both; the tail starts as before, independently of the instances.
- **Messages pass the ingest gate.** Every loop emits through serve's
  one ingest sink, so the upgrade-window gate applies (§7.1).
- **Start and stop order.** Serve resolves the deployment, decides the
  tail, builds the status probes and binds the ingest gate; only then
  does the scheduler start, so no cycle can emit before the gate
  exists. This holds on the normal and the upgrade startup paths. Each
  started instance logs one line,
  `recall serve: connector instance "<name>" (<kind>) started: cycle interval <d>`.
  On shutdown serve first waits for the legacy tail and the upgrade
  engine
  ([The store closes after its writers stop](#serve-posture-the-store-closes-after-its-writers-stop));
  then the scheduler is the first of the runtime's workers stopped,
  before the chunk and embed workers, within the per-worker stop
  budget.

### Isolation and restart

Each instance runs in its own goroutine, so one instance's failure or
panic never reaches another. The runner's `RunAll` is not used,
because it recovers no panic.

- **A panic** in an instance's loop is recovered and logged with its
  stack (the line contains `recovered panic`).
- **A connector or runner that cannot be built**, and **a loop that
  returns an error**, are logged.
- **Restart.** In every case the instance waits one `cycle_interval`,
  then builds a fresh connector and runner and starts its loop again,
  so no state from the failed loop is reused. The wait ends early only
  when serve stops.
- **The scheduler writes no health.** The runner records it (§1d). A
  failed health write is logged as
  `recall connector: instance "<name>": <error>`.

### Health is durable state

Each instance's health is the `connector_health` row its cycle writes
(§1c, §1d). Status reads those rows on every call; nothing is held in
serve's memory. So serve's `recall_status` and one-shot
`recall status` report the same health for the same state directory,
and one-shot status reports it while serve is down.

For each enabled instance, sorted by name, status shows:

- **name**;
- **state**: `ok`, `backfilling`, or an error class (§1.4);
- **line**: the 1-based line, only for `malformed_source` when the
  stored detail carries one. It is parsed from the detail by
  `ingest.HealthDetailLine`, beside the function that writes it. The
  detail's text is not shown;
- **last successful cycle**, in UTC;
- **rate limited**: whether the instance is being rate limited, from
  the first rate limit until a cycle meets none, whatever the state
  shows ([Rate limits](#rate-limits));
- **thread horizon and re-read window** (D), for an instance whose kind
  tracks thread replies within a horizon. They come from the instance's
  configuration (`config.ConnectorInstanceConfig.ThreadWindows`, the
  same loaded `connectors.yaml` that decides the enabled set), not from
  durable state, and are shown even before the first health row. Each
  process reads its own `connectors.yaml`, so after an edit without a
  serve restart the one-shot `recall status` shows the new values while
  serve's `recall_status` still shows, and serve still runs with, the
  old ones, exactly as for the enabled set (D37);
- **rescan window and period**, for an instance whose kind runs a
  trailing rescan ([The trailing rescan](#the-trailing-rescan)): its
  `rescan_window` and `rescan_period`, read from the configuration
  (`config.ConnectorInstanceConfig.RescanWindows`) exactly as the
  thread windows are, and shown to every caller;
- **request counts** per source method, admin only: the requests in
  the last 60 minutes and the busiest single minute
  ([Request accounting](#request-accounting)), read from
  `connector_request_counts` (§1c) on the status call's clock;
- **DM-list warning** (`dm_list_warning`), present only when at least
  one partner is left out: its count for every caller, and the left-out
  partners' poster IDs for admin only, read from
  `connector_list_exclusions` (§1c) in the same statement as the health
  row, so one read sees one write.

An enabled instance with no health row yet shows its name, and its
thread windows, rescan settings and request counts when it has them.

The block carries no conversation or member identity, and no poster
identity except the DM-list warning's poster IDs. Every caller sees the
same block, except the request counts and those poster IDs, which
core's caller-scoped status removes for every caller but admin (naming
the left-out bots would reveal that their DMs with the token owner
exist)
([read-path-visibility.md §9](read-path-visibility.md#9-status)). It appears as the JSON key `connectors`
(before the caller block and the conversation rows) and as a table
after the mode lines, before the caller line and the supervisor block,
with `-` for a missing value. It is omitted in open
mode, under a config error (the enabled set is unknown, mode
`undetermined`), when no instance is enabled, and when the health read
fails.

### Status rows are durable state

In a connector deployment status also shows one row per conversation,
for the callers allowed to see it. Like health, every row is read on
every status call from durable state, in one statement and so one read
snapshot (`store.ConversationStatusRows`), and nothing is held in
serve's memory. So serve's `recall_status` and one-shot `recall
status` report the same rows for the same state directory, including
while serve is down. A row combines:

- **the conversation** (`conversations`, §1c): its reference, current
  name and kind;
- **its ingest state** (`conversation_ingest_state`): backfill in
  progress or complete, the last successful sync, the last sync's
  error class and the fetched count;
- **its membership snapshot state** (`membership_snapshots`): the last
  attempt's result, time and error class, and the last successful
  snapshot, its completeness and its age;
- **the stored-item count** for the conversation's (instance, native
  ID), from `item_conversation_counts`
  ([read-path-visibility.md §5](read-path-visibility.md#restricted-browse-migration-010)).

Which conversations get rows, and what each holds:

- **Only those currently included.** A conversation the selection
  rules include (`included`) has a row; one no longer included has
  none, and its items stay where they are. Rows are sorted bytewise by
  reference.
- **State rows are created lazily.** A conversation with no ingest
  state yet reads as never synced, backfill in progress, no error and
  fetched count 0; one never snapshotted reads as snapshot result
  `never`; one storing nothing has stored count 0.
- **Fetched versus stored is the backfill completeness check.** The
  fetched count excludes exactly the messages the connector skips
  (§1c), so once backfill is complete the two counts agree unless
  something was lost.
- **Admin's `lag`** is the time since the conversation's newest stored
  message, read from the newest item's timestamp over its (instance,
  native ID), and is null when nothing is stored.

Which rows a caller sees, and which fields reach it, are decided by
caller-scoped status in core
([read-path-visibility.md §9](read-path-visibility.md#9-status)). The
row read takes the caller's store restriction, so it never returns a
conversation the caller's message reads cannot reach.

### The ingest-path rules

In a connector deployment status reports the ingest path not
operational when an enabled instance:

- **is in `auth` error**:
  `connector instance "<name>": auth error`; or
- **has had no successful cycle within 5 minutes**, measured from the
  status call. Stale means strictly older than 5 minutes; exactly 5
  minutes is still within. An instance with no row, or with a row but
  no successful cycle yet, counts as having had none. There is no
  startup grace: right after serve starts, the ingest path reads not
  operational until each enabled instance's first successful cycle.
  The reason is
  `connector instance "<name>": no successful cycle within 5 minutes`,
  with ` (state <state>)` appended when a row exists.

Backfill alone never makes the path not operational: a `backfilling`
instance with a recent successful cycle is healthy. Neither does
`rate_limited` nor a cycle condition such as one unavailable
conversation: a cycle with a condition is successful, and a rate limit
counts only if waiting it out keeps every cycle from succeeding within
5 minutes. Disabled instances are ignored.

- **Choosing the reason.** The existing conditions (upgrade window,
  database, embedder, chunker, tail) keep their reasons and take
  precedence. Among instances the first by name that breaks a rule
  gives the reason, and within one instance `auth` is named before
  staleness.
- **The health read fails.** If reading the rows fails, times out or
  panics, the block is omitted and, unless an existing condition
  already holds, the reason is `connector health unavailable`.
- **The interval and the window.** The 5-minute window is fixed. With
  a `cycle_interval` of 5 minutes or more, a healthy instance reads
  not operational between cycles.
- **Status only.** These rules decide what status reports. The query
  and ingest refusal gates never read connector health, so a stale or
  failing instance never refuses a query, an annotate or another
  instance's messages.

### The tail signal

The legacy tail's signal (§5) applies unless at least one instance is
configured, enabled or not, and the legacy tail is not configured.
Then status does not report `ingest tail unavailable`. Serve and
one-shot status apply the same check that decides whether serve starts
the tail. Two consequences of this literal rule:

- a directory that is a connector deployment only through the latch
  ([read-path-visibility.md §2a](read-path-visibility.md#the-latch)), with no instance configured and no legacy tail, still
  reports `ingest tail unavailable`;
- under a config error the instances are unknown, so the tail signal
  keeps applying.

### Malformed-source recovery

A malformed JSONL source shows as `malformed_source` with its line
until the file is fixed; the next cycle then resumes and, once it
succeeds, the instance is healthy again. What each error stops and
applies is in [JSONL errors](#jsonl-errors).

---

## 1k. The Slack connector

A `kind: slack` instance reads one Slack workspace through the Web API
with a user token. The connector is
[`internal/ingest/slack/slackconn`](../../internal/ingest/slack/slackconn/doc.go);
serve builds it in
[`internal/serve`](../../internal/serve/connectors.go). It is a
connector like any other (§1.1, §1d) and is separate from the legacy
Slack tail (§1.5, §2 onward): the two share no code path, token or
environment variable, both may run in one serve, and neither depends
on the other. The legacy tail's token variables
(`RECALL_SLACK_APP_TOKEN`, `RECALL_SLACK_BOT_TOKEN`,
`RECALL_SLACK_TOKEN`) play no part in the connector.

The connector lists the allowlisted channels and the token owner's
1:1 DMs with qualifying bots
([Which DMs are included](#which-dms-are-included)), reads their
history and threads
([Channel history](#channel-history-the-walk)), re-reads their newest
stretch for edits and deletes
([The trailing rescan](#the-trailing-rescan)), follows the threads
older than D once per rescan period when D is below the horizon
([The older band](#the-older-band-the-q32-fallback)), reports posters from
`users.info` and `bots.info` ([Posters and the
directory](#posters-and-the-directory)), reads membership from
`conversations.members` ([Membership from
conversations.members](#membership-from-conversationsmembers)) and
renders user mentions through the contract's render step
([Mentions](#mentions)).

### Configuration

The `slack` kind's keys (`channels`, `token_key`, `thread_horizon`,
`thread_reread_window`, `rescan_window`, `rescan_period`, `dm_include`,
`dm_bots_add`, `dm_bots_only`) are checked by the same loader and error rules as every other key
(§1h). Their invariants:

- **One native-ID rule.** Each `channels` entry must pass
  `ident.ValidateComposableNative`, the one definition of a native
  conversation ID (no `:`, so `channelID:ts` external IDs stay
  unambiguous). The allowlist is a set: a repeated ID counts once, in
  first-seen order. An empty or absent allowlist is valid and reads
  no channel; DMs with `dm_bots_add` bots can still be read. Each `dm_bots_add` and `dm_bots_only` entry, a native user
  ID, passes the same rule, and each list is a set the same way.
- **An absent DM list is not an empty one.** An absent `dm_bots_only`
  is unset and restricts nothing; `[]` is set and admits no bot. A DM
  list key present with no value (null) is refused as `empty_value`
  rather than read as either. `dm_include` is a boolean, default true.
- **`token_key` names a key, never a token.** It is required, must be a
  valid secrets-file key name, and must not be the admin key
  (`admin_secret`), so a connector can never be handed the admin
  secret. The secrets file's own parser ignores keys it does not use,
  which is why these checks live in `connectors.yaml`'s loader.
- **`thread_reread_window` never exceeds `thread_horizon`.** Both are
  positive; the window defaults to the effective horizon. A shorter
  window moves the part of the horizon older than it to a once-per-period
  re-read ([The older band](#the-older-band-the-q32-fallback)).
- **The rescan keys stand alone.** `rescan_window` (default 7 days,
  `config.DefaultSlackRescanWindow`) and `rescan_period` (default 15
  minutes, `config.DefaultSlackRescanPeriod`) are positive durations
  bounded by no other key. Serve always gives the connector both, so
  every served Slack instance runs the rescan.

Each rule is reported with its problem kind and key, and none echoes a
value (§1h). Five kinds are specific to these rules: a malformed
`channels` entry is `malformed_channel_id`, a malformed (or null)
`dm_bots_add` or `dm_bots_only` entry is `malformed_user_id`, an
invalid `token_key` name is `malformed_token_key`, a `token_key`
naming the admin key is `token_key_is_admin_key`, and a window longer
than the horizon is `reread_window_over_horizon`. The rest use the
generic kinds: an absent or empty `token_key` is
`required_key_missing`; a bad `thread_horizon`,
`thread_reread_window`, `rescan_window` or `rescan_period` is
`malformed_duration` or `non_positive_duration`; a DM key or one of
these four duration keys with no value is `empty_value`; a duration
key that is not a scalar is `wrong_type`; and a `dm_include` that is
not a boolean, a DM list that is not a list or an entry that is not a
string is `wrong_type`. The DM keys and the rescan keys in a `jsonl` entry are
`unknown_key`.

### The connector app

The connector reads through its own recall-owned internal Slack app,
defined by
[`slack-connector-app-manifest.yml`](../../slack-connector-app-manifest.yml)
in the repo root. It is not the legacy tail's app
([`slack-app-manifest.yml`](../../slack-app-manifest.yml)), which it
neither replaces nor changes. The manifest's invariants:

- **Exactly the pinned user scopes:** `channels:history`,
  `groups:history`, `channels:read`, `groups:read`, `users:read`,
  `im:history`, `im:read`, all read-only. No `mpim` scope, no write
  scope.
- **No bot user and no bot scope**, so every call is made with the user
  token and the connector sees what the installing user sees.
- **No event subscriptions and no Socket Mode** (the connector polls,
  [Web API polling only](#web-api-polling-only)), **no distribution**
  (`org_deploy_enabled` false; never listed publicly) and **no app-level
  token** (the manifest format cannot express one; none is created).
- **Pinned by a test.**
  [`internal/ingest/slack/connector_manifest_test.go`](../../internal/ingest/slack/connector_manifest_test.go)
  fails on any drift in the scope list or the settings above. The header
  comment justifies each scope.

The operator creates the app from the file and stores its user token
([Operator setup §3f](../operator/setup.md#3f-the-slack-connector)); the
rate tiers, their re-verification date and the request budget are
recorded there too.

### Access: the token and its owner

- **The token comes from the secrets file**, under the key `token_key`
  names. Serve hands the connector a token provider that re-reads the
  secrets file, with every load check, at each authentication, so a
  token fixed or rotated in the file is used at the next
  authentication without a restart. The connector package itself
  reads no file and no environment variable (§1.6).
- **Checked before any request.** The value must have a user token's
  structure: the `xoxp-` prefix followed by visible ASCII only. This
  checks shape, not validity. A missing file or key, a secrets file
  that failed its load checks, or a value of another shape fails as
  `auth` before anything is sent.
- **Errors name the key, never the value.** Every `auth` detail names
  the secrets-file key. The token appears in no error, log, health or
  status text; its one use is the `Authorization` header of the
  connector's own requests. Requests are `POST`s that never follow a
  redirect, so the header cannot be carried to another host.
- **The owner comes from `auth.test`.** The first cycle after a start
  authenticates, and `auth.test` is its first request. The token
  owner's user ID it reports is kept in memory; no user ID is
  configured or hard-coded. Later cycles do not authenticate again.
- **A refused token heals itself.** A token Slack refuses, at
  `auth.test` or on any later call, fails as `auth` naming the key and
  stops the cycle; the runner then waits and retries at most once every
  5 minutes ([Authentication failures](#authentication-failures)). The
  connector's retry (`Reauthenticate`) reads the token through the
  provider again, so from the secrets file afresh, checks its shape and
  calls `auth.test`. A token fixed or rotated in the file is therefore
  picked up at the next retry, the first cycle at least 5 minutes after
  the last attempt, with no restart; on
  success the cycle resumes from the stored cursors.

### Web API polling only

The connector polls the Web API. It uses no Socket Mode and no Events
API. Rationale: the core is pull-driven (§1d), so each cycle asks the
source for what it needs and durable cursors give catch-up after any
outage with no second path; polling needs only outbound HTTPS and the
user token, with no app-level token, no event subscription and no
reachable endpoint.

### One client, counted and paced

Every Slack request goes through one client. That is what makes the
request accounting exact by construction, and later Slack code calls
Slack only through it.

- **A fixed method set.** The client calls only the methods in the
  tier table and refuses any other before sending.
- **The tier table is the one source of rates.** Each method's Slack
  rate tier and its floor (requests per minute) are written down once,
  in code (`slackconn.Tiers`), with the date Slack's documentation was
  last re-checked (`slackconn.TiersVerified`). The pacer and the
  request accounting read it; no other place states a rate. The
  numbers and the verification date for operators are in the operator
  guide ([Rate limits](../operator/setup.md#rate-limits)).
- **Every request counts.** Requests are counted per method at the
  transport, whatever the answer: success, a Slack error, a 429, a 5xx
  or a network failure, retries included, `auth.test` included. Nothing
  is counted per conversation. The client also keeps each count by the
  UTC minute it was sent in, on its clock, and the connector hands them
  to the runner (`ingest.RequestCounter`), which records them durably
  per instance and per Web API method at the end of every cycle and at
  shutdown ([Request accounting](#request-accounting)). Status shows
  them to admin only, as each method's requests in the last 60 minutes
  and its busiest single minute, so the operator can measure the budget
  below ([The request budget](../operator/setup.md#the-request-budget)); both status surfaces read the same stored counts.
- **The budget rule.** At steady state each method should use at most
  half its tier floor, judged on its 60-minute count; that is a target
  the operator measures from the counts, not something the client
  enforces. What the client enforces is the floor: each method is paced
  to at most its floor in any one-minute window on the injected clock.
  A burst (backfill, or a full poster refresh) may reach the floor in a
  single minute and waits rather than exceeds it, so a cycle may
  stretch; cycles never overlap.
- **`Retry-After` is honoured per method.** An HTTP 429 holds that
  method, and only that method, until its `Retry-After` has elapsed
  (a minute when the header is missing or unusable). The limited call
  is then retried, never skipped. Each 429 is reported to the runner
  (`ingest.RateLimitObserver`) before the wait, so status shows the
  instance as rate limited during the wait, and the cycle still
  succeeds when the retry does ([Rate limits](#rate-limits)). The
  flag shows alongside an unavailable conversation reported in the same
  cycle, whose state outranks `rate_limited`.

### Errors map to the closed classes

Every failure is one of the six classes (§1.4), and its detail names
the method and Slack's error code, never source data:

- the token refused, such as missing, invalid, revoked, expired, of
  the wrong type or lacking a scope, or the account or workspace
  refusing it: `auth`;
- a conversation or thread that is not found, not joined or not
  accessible: `conversation_unavailable`;
- Slack's `ratelimited` code: `rate_limited`;
- a network failure, an HTTP 5xx or Slack reporting its own failure:
  `source_unavailable`;
- an answer that does not decode: `malformed_source`;
- any other code (a request recall built wrong, or an answer it does
  not expect): `internal`.

The full code list is `slackconn.ErrorCodeClasses`.

### Which conversations

- **Exactly the allowlist.** The included channels are the `channels`
  allowlist and nothing else; the connector discovers no channel. DMs
  enter only through the DM rule
  ([Which DMs are included](#which-dms-are-included)), never through
  the allowlist.
- **Descriptors come from `conversations.info`.** Each allowlisted ID
  is described every cycle, in allowlist order: its current name and
  its kind. The kind is read only from Slack's kind flags, never from
  the ID's prefix, because a private channel may carry a `G` ID and a
  group DM a `C` ID.
- **A DM-kind ID is never read through the allowlist.** An allowlisted
  ID that Slack reports as a 1:1 DM or a group DM is not listed as an
  allowlisted conversation. DMs enter only through the DM rule, so an
  allowlisted ID that is the owner's 1:1 DM with a qualifying bot is
  still included, as a DM.
- **An unavailable conversation keeps its place.** If one Slack reports
  as unavailable was listed earlier in the process, it stays listed
  with its last descriptor, so its own reads fail and its membership
  ages out, rather than vanishing.
- **Either is a condition, not a failure.** The first such ID in
  allowlist order is the cycle's condition (`CycleCondition`, §1.1):
  health shows `conversation_unavailable` with a fixed detail that names
  no ID, while the other conversations are read and the cycle still
  succeeds, so the ingest path stays operational.
- **Any other failure is instance-wide.** It fails the conversation
  listing and so the cycle (§1d).
- **An `auth` code about one conversation stops the instance.** A Slack
  error code mapped to `auth` (`slackconn.ErrorCodeClasses`) that
  concerns a single conversation, such as `ekm_access_denied` or
  `team_access_not_granted`, stops the whole instance like any `auth`
  failure ([Authentication failures](#authentication-failures)); it is
  cleared by removing that channel from the allowlist.

### Which DMs are included

With `dm_include` on (the default), the connector also includes the
token owner's 1:1 DMs with qualifying bots
([`slackconn/dms.go`](../../internal/ingest/slack/slackconn/dms.go)).
The connector implements `ingest.ConversationSelector` (§1.1), so each
cycle it holds the runner's selection view, and `Conversations` lists
the selected DMs after the allowlisted channels. The keys and their
use are in the operator guide
([DMs with bots](../operator/setup.md#dms-with-bots)).

- **Discovery is one listing per cycle.** `users.conversations` with
  `types=im`, paged to the end through the counted, paced client
  ([One client, counted and paced](#one-client-counted-and-paced)).
  Group DMs are never asked for. A failed page or a repeated paging
  cursor fails the listing, and so the cycle, instance-wide (§1d).
- **The rule.** A DM with partner P is included only when P meets, in
  this order:
  1. **membership**: P is a fresh current member of an allowlisted
     channel in the selection view, or P is on `dm_bots_add`. Only
     allowlisted channels count, never a DM's own membership, so an
     included DM cannot keep itself included;
  2. **`dm_bots_only`**: it is unset, or P is on it. A set, empty list
     admits no one;
  3. **bot flag**: P's bot flag is true. An unknown flag is not a
     bot.

  The eligible set is therefore (the bots in an allowlisted channel
  plus `dm_bots_add`) intersected with `dm_bots_only` when it is set,
  each with a true bot flag.
- **The bot flag comes from recall first.** The stored flag in the
  selection view is used when it is known. Otherwise `users.info` is
  asked, and only about a partner that passed condition 1, whatever
  condition 2 says; the answer's `is_bot` is read tri-state, so an
  answer without it leaves the flag unknown. Selection asks about a
  partner once after each full poster refresh, so a partner with no
  stored flag can be asked in the first cycle and again in the second,
  because the start-up full refresh begins a new period. A lookup that
  fails about the partner keeps the last known flag: the poster
  directory's last good answer, else selection's own last answer, else
  unknown. A lookup that gets no answer at all (the second
  kind under [Posters and the directory](#posters-and-the-directory))
  fails the listing, so no included flag changes that cycle.
- **Why the lookup is restricted.** Condition 1 is judged from
  recall's own data and config before anything is asked about P, so a
  human the owner DMs, who is in no allowlisted channel and on no
  list, is never looked up and leaves no trace. Selection's lookups go
  through the poster directory, so one answer also serves the cycle's
  later lookups, but they never create a poster: a poster report is
  made only for an ID the runner requests in `Posters`. Mention
  resolution and the poster refresh are unaffected.
- **Never included, and no record.** The owner's self-DM, group DMs,
  bot-to-bot DMs (the owner is not a party, so they are never listed),
  DMs with humans, and every other DM the rule does not select are not
  listed. They get no conversation, membership or poster record, and
  nothing is read from them.
- **An included DM follows the channel path.** It is listed as kind
  `dm` with no name. Its membership is exactly its two parties, the
  token owner and P, reported complete without a request. History,
  backfill, threads, the newest D, skipped messages, the fetched
  count, mentions and external IDs are those of a channel.
- **The rule is applied every cycle.** A DM whose partner stops
  qualifying (no longer in an allowlisted channel, its flag no longer
  true, dropped from a list) is no longer listed and falls under the
  generic deselection
  ([Selection and deselection](#selection-and-deselection)): it is no
  longer read, nothing is deleted, and its items become admin-only
  once its membership is stale. `dm_include: false` lists no DM and
  makes no DM-selection request; both lists then have no effect.
- **The DM-list warning.** The partners that pass condition 1 and have
  a true bot flag but fail condition 2 are the bots `dm_bots_only`
  leaves out whose DM would otherwise be included. An empty
  `dm_bots_only` counts every such bot; a `dm_bots_add` bot not on
  `dm_bots_only` counts. Nothing is counted when `dm_bots_only` is
  unset or `dm_include` is `false`, and never a partner in no
  allowlisted channel and on no list, a non-bot or an unknown-flag
  partner. The connector reports them through the generic
  `ingest.ListExclusionReporter` (§1.1); core persists them with the
  cycle's health only after a successful listing, replacing the stored
  set and clearing it when empty, and a failed listing keeps it (§1c,
  §1d). Status shows the count to every caller and the poster IDs to
  admin only (§1j). They get no descriptor, membership or poster
  report.

**Timing.** The selection view is built before the cycle's membership
refresh (§1.1), so it reflects earlier cycles. On a fresh state, a DM
that qualifies through channel membership is first included in the
second cycle, the first whose view holds the channel's first
membership snapshot. After serve has been down
longer than `membership_max_age`, the first cycle sees no fresh
channel membership, so such DMs are deselected for that one cycle and
included again on the next. This is accepted: nothing is deleted,
condition 1 is judged strictly from fresh data, and the DM's own
membership is stale after such an outage anyway, so its items are
admin-only until it is refreshed. The DM's status row can be absent
for that one cycle interval. A failed selection lookup keeps the last
known bot flag (the poster directory's last good answer, else
selection's own, else unknown), so after a restart, before the new
process's poster refresh has looked the partner up, a `dm_bots_add`
bot with no fresh channel membership whose lookup fails has an unknown
flag and its DM is left out until a lookup answers. This is accepted:
nothing is deleted.
The DM-list warning follows the same view: on a fresh state a bot
that qualifies through channel membership is first counted in the
second cycle, and a left-out bot not on `dm_bots_add` that leaves every
allowlisted channel stops counting two cycles later, because one
cycle's membership refresh records the departure and the next cycle's
selection reads it.

### Messages: mapping and the fetched count

Each Slack message maps to one contract message
([`slackconn/mapping.go`](../../internal/ingest/slack/slackconn/mapping.go)):

- **IDs.** The message ID is the message's `ts`; the conversation is
  the channel's native ID. The external ID is `channelID:ts`, composed
  by the legacy mapping's own helper (`slack.ExternalID`), so both
  paths spell it the same way ([Connector external IDs](#connector-external-ids)).
- **Thread root.** A reply's root is its `thread_ts`. A message whose
  `thread_ts` equals its own `ts` is a root keyed by its own `ts`.
  Slack gives a parent a `thread_ts` only once it has its first reply,
  so a message fetched before that has no root; when its first reply
  is stored, core re-keys it as a late root, which is not an edit
  ([Thread keys](#thread-keys)).
- **Author.** Resolved through the directory
  ([Attribution and the author name](#attribution-and-the-author-name)).
- **Text.** The raw source text, from which core decides edits (§1d).
- **Mentions.** The user IDs the raw text mentions, each once, in
  order of first mention ([Mentions](#mentions)).

**One definition of "skipped".** The closed skip list of subtypes and
the no-content rule (a message with no text, such as a file-only post)
are one exported predicate in the legacy mapping
([`mapping.go`](../../internal/ingest/slack/mapping.go),
`slack.IsSkippedMessage`), which the legacy mappers and gap repair
also use. A skipped message is never emitted, so it is never stored
and never counted. It is the only exclusion from the fetched count
(§1c): every other message the connector fetches is emitted, so
fetched equals stored when nothing is lost.

A `ts` or `thread_ts` that does not parse fails the conversation's
step as `malformed_source`; the detail names the method, never the
value. A message with neither a user nor a bot ID is not skipped, so
it is emitted and counted like any other
([Attribution and the author name](#attribution-and-the-author-name)).

A reply also sent to the channel appears both in history and in its
thread with the same `ts`, so it maps to the same message either way;
core stores it once and counts it once.

### Channel history: the walk

The backfill and every later cycle read a conversation the same way:
a **walk** over history, newest first
([`slackconn/history.go`](../../internal/ingest/slack/slackconn/history.go)).

- **One `Fetch` is one step.** Either one `conversations.history`
  page, or every `conversations.replies` page of one queued thread.
  Each history page sends explicit `oldest` and `latest` timestamp
  bounds; the next page's `latest` is the oldest `ts` of the page
  before, so the walk never depends on the order of messages within a
  page. Slack's paging cursor is used only inside one thread's fetch
  and is never stored, because it need not survive a restart.
- **The cursor is the walk.** The stored cursor is versioned JSON
  holding the conversation's high-water mark (the newest history `ts`
  recall has fetched), the walk's bounds and the threads still queued,
  and any trailing rescan or older-band re-read in progress
  ([The trailing rescan](#the-trailing-rescan),
  [The older band](#the-older-band-the-q32-fallback)).
  The runner stores it only after the step's messages are stored
  (§1d), so a restart resumes the walk with no gap; a step stored
  without its cursor is fetched again, and idempotent re-delivery
  stores nothing twice.
- **The budget.** Because a step is a whole thread, a backfill cycle
  can overrun the backfill budget (§1d) by one thread rather than one
  HTTP page.
- **A deleted thread.** A thread Slack answers `thread_not_found` for
  (its root was deleted meanwhile) yields nothing and leaves the
  queue, so it cannot wedge the conversation. Its root's mark moves to
  the parent's `latest_reply` ([Thread state: the
  mark](#thread-state-the-mark)), so the thread is not asked for again
  until `latest_reply` advances.

### Backfill

A conversation with no stored cursor is backfilled over its **full
history**, as far back as Slack returns it. Every top-level message
that is not skipped is emitted, and every thread parent found is
queued for **all its replies, whatever the parent's age**. When the
history is exhausted and no thread is queued, the walk reports
`CaughtUp` and the conversation is backfill-complete. The newest
history `ts` the backfill read becomes the high-water mark, so a
message posted while the backfill ran is newer than it and the first
later cycle picks it up.

During the backfill a reply also sent to the channel is emitted from
history and again with its thread. Suppressing one copy could lose the
reply when its root is not in history; the cost is one `unchanged`
outcome per such reply.

### Each later cycle: the newest D

Once a conversation's backfill is complete, each cycle starts one
**pass**: a walk over the newest D (`thread_reread_window`), up to the
present. When the high-water mark is older than D (after downtime),
the pass reads back to the mark instead, so every top-level message
newer than it is read whatever its age: that is the catch-up after
downtime ([Cursors and catch-up](#cursors-and-catch-up)). A pass interrupted by an error resumes from its stored cursor
next cycle rather than restarting.

**The emission rule.** A pass re-reads the newest D to observe thread
activity, but emits only messages recall has not fetched:

- top-level messages newer than the high-water mark, each new parent
  with all its replies;
- for an already-fetched parent inside D, the replies newer than its
  thread mark (below), fetched only when Slack's `latest_reply` for
  the parent has moved past the mark. A parent whose `latest_reply`
  has not moved costs no `conversations.replies` request. A parent
  that has replies and no mark is a message that gained its first
  reply after it was fetched: its replies are fetched and core re-keys
  it as a late root;
- a reply also sent to the channel, newer than the high-water mark,
  whose root lies before D (the pass follows the threads inside D
  itself), unless the root's mark already covers it.

The per-cycle path never re-delivers a message recall has fetched, so
a source edit or delete of a fetched message is not seen by this path;
the trailing rescan is the path that re-delivers fetched messages to
detect edits and deletes ([The trailing rescan](#the-trailing-rescan)).
The older band re-delivers only incidentally, in two narrow cases core
takes as `unchanged`
([The older band](#the-older-band-the-q32-fallback)).
Rationale: edit and delete semantics then live in one place, a top-level
edit inside D is never counted twice, and no cycle hashes D's worth of
messages.

**D and the horizon.** `thread_horizon` defaults to 30 days, and D
defaults to the effective horizon and never exceeds it (the loader
refuses a longer window, [Configuration](#configuration)). At the
defaults every thread inside the horizon is followed every cycle. With
D below the horizon, the pass follows the threads inside D and the
part of the horizon older than D is followed once per `rescan_period`
([The older band](#the-older-band-the-q32-fallback)).

### Thread state: the mark

Per-root thread state (§1c, migration 012) records, for each thread
root inside the horizon, the **mark**: the newest reply recall has
fetched in that thread.

- **The mark is the newest reply fetched, skipped replies included.**
  A thread whose newest reply is skipped (a skip-list subtype or a
  file-only post) then has a mark equal to its `latest_reply` and is
  not fetched again; counting only stored replies would re-fetch it
  every cycle. A fetch that returns nothing newer leaves the mark
  unchanged, except as below.
- **A whole-thread read moves it to `latest_reply`.** When a thread
  fetch has read the whole thread (its last page reports no more, or
  Slack answers `thread_not_found`) and the parent's `latest_reply` is
  newer than the newest reply fetched, the mark moves to
  `latest_reply`. Its newest replies were deleted, or Slack no longer
  serves the thread, so no reply up to `latest_reply` exists to store;
  without this the parent would be fetched again every cycle for up to
  D. The thread is then fetched again only when `latest_reply`
  advances. The queued threads in the cursor carry `latest_reply`, so
  the rule survives a restart. It does not apply when paging stopped
  early (more pages reported with an empty or repeated paging cursor),
  since unread replies could lie before `latest_reply`, nor when
  `latest_reply` is later than the request's `latest` bound (recall's
  clock behind Slack's), since replies up to it were not asked for.
- **It moves only after its replies are stored.** The connector reads
  marks through core (`ingest.ThreadState`, §1.1) and returns new ones
  with the step that fetched the replies; the runner records them with
  that step's cursor, in one transaction, only after every message of
  the step is stored. A gate refusal, a failed step or a crash
  therefore never moves a mark past a reply recall could store and has
  not, and a mark never moves backwards. A mark may name a reply
  recall never stored: a skipped one, or one Slack reports in
  `latest_reply` but no longer serves.
- **Only roots inside the horizon have one.** A root older than the
  horizon (measured when the walk began) gets no mark, and when a walk
  ends the thread state of roots that have left the horizon is pruned.
  Pruning removes thread state only, never an item.

### The horizon gap

After the backfill, a new reply to an already-fetched parent older
than the horizon is **not tracked**: no pass fetches that parent's
thread (the pass follows the threads inside D), no older-band re-read
reaches it (the band follows those between D and the horizon,
[The older band](#the-older-band-the-q32-fallback)), and its thread
state is pruned. Such a reply
reaches recall only if it is also sent to the channel, where it
appears in history. This is an accepted invariant, not a defect:
Slack reports a thread's new activity only on the parent's history
entry, so following every old thread would mean re-reading the whole
history, a request cost that grows without bound. D bounds each
cycle's reads and the horizon each period's, and backfill still
fetches every thread's replies once, whatever the parent's age.

### The trailing rescan

The per-cycle path never re-delivers a fetched message, so it never
sees an edit or a delete. The trailing rescan does, for messages and
thread replies posted inside `rescan_window`
([`slackconn/rescan.go`](../../internal/ingest/slack/slackconn/rescan.go)).

- **What it re-reads.** The conversation's history over one range:
  from the start of the window (the rescan's start minus
  `rescan_window`, rounded up to a whole second) to one minute before
  the rescan began, on a whole second. Then the replies inside the
  same range of every thread whose root is inside the thread horizon
  and either has thread state whose latest fetched reply is inside the
  window (parents older than the window included) or was found by the
  rescan's own history pages (a tombstoned parent included). A thread
  whose root is beyond the horizon is skipped.
- **How often, and where in the cycle.** Each included conversation,
  channels and included DMs alike, is rescanned once per
  `rescan_period`, measured from the start of its last rescan that
  ended, on the injected clock. A due rescan runs in the cycle's
  polling step (§1d), right after that conversation's steady-state
  pass, as further `Fetch` steps of the same conversation: one step is
  one history page or one thread's replies, and the last step reports
  `CaughtUp`. A conversation still backfilling is never rescanned; its
  first rescan follows its first steady-state pass. With D below the
  horizon the older-band re-read shares this schedule: it starts with
  each rescan and its steps run first, then the rescan's own, which it
  leaves unchanged ([The older band](#the-older-band-the-q32-fallback)).
- **The schedule is in memory; the progress is in the cursor.** The
  first rescan after the process starts is due at each conversation's
  first steady-state pass, so a restart only brings the next rescan
  sooner, never later. A rescan in progress is held in the stored
  cursor, so one cut short by a restart or a failed step is finished
  in a later cycle, whatever the schedule says.
- **Edits are decided by the raw-text hash.** Every message and reply
  the rescan reads that the connector does not skip is re-delivered,
  and core decides
  ([Connector edit detection](#connector-edit-detection)): an
  unchanged one queues nothing, a changed one is one edit-propagate
  row, and one `recall` does not hold is stored as new. A changed
  message is rendered again with the names current then; an unchanged
  one never is ([Mentions](#mentions)).
- **Deletes are decided by absence.** Each range the rescan has read
  completely goes with its page as a presence report (§1.1). A range,
  top-level or thread, is read completely only when Slack answers
  `has_more` false and no `next_cursor`; a `has_more` false answer
  that carries a cursor is followed. Every
  history page reports the whole seconds it has read completely as a
  top-level range, and every thread reports its replies inside the
  window as that root's thread range. Core deletes the stored items of
  the range the report does not name
  ([Presence-derived deletes](#presence-derived-deletes)). A parent
  deleted while it has replies, which Slack keeps as a tombstone, is
  skipped, so it is absent from its top-level range: its item is
  deleted and its replies are kept. A thread Slack no longer has
  (`thread_not_found`) is an empty thread range, so its stored replies
  inside the window are deleted; it is not a conversation error.
- **An interrupted pass derives no deletes.** A step that fails (an
  error, a gate refusal, a page core could not store) reports nothing
  and is done again in a later cycle, and a thread whose paging ends
  early reports no range. Slack's `ratelimited` answer interrupts a
  step; an HTTP 429 is waited out inside the call
  ([One client, counted and paced](#one-client-counted-and-paced)).
- **The fetched count.** Each delete takes the conversation's fetched
  count down once, like any delete, so the count stays the messages
  fetched and not since seen deleted (§1c). A re-delivered message
  adds nothing to it.
- **When a change is reflected.** An edit or delete inside the window
  is reflected within about one `rescan_period` plus one
  `cycle_interval`, 17 minutes at the defaults. That is the shape of
  the schedule: a rescan is due a period after the last one started,
  and a due rescan waits for the conversation's next steady-state
  pass, which comes once per cycle. The range ends one minute before
  the rescan began, so a message posted while the rescan reads (Slack's
  clock a little behind `recall`'s, or a message reaching history
  late) is never inside a reported range; the per-cycle path fetches
  it, and the next rescan covers it.
- **Its cost is counted and its emissions gated.** Every request goes
  through the counted, paced client and appears in the per-method
  counts ([One client, counted and paced](#one-client-counted-and-paced),
  [Request accounting](#request-accounting)). Its messages and
  presence reports pass the ingest gate like any other (§7.1).
- **Its timing is proven hermetically.** The schedule and the ranges
  are read on the connector's injected clock, so tests drive them with
  the fake Slack and a test clock, never by waiting.

Unlike the legacy tail's gap repair
([§4.6](#46-delete-detection--external-id--window-discipline)), which
runs at every reconnect over the gap since its high-water mark and
decides deletes itself from a store lister, the rescan runs on a
schedule over a fixed trailing window, and core decides its deletes
from presence reports, so the connector never sees the store.

**Gaps, accepted.**

- **Edits and deletes older than the window are never picked up.**
  Re-reading the whole history every period would cost requests
  without bound; the window bounds the rescan's cost, as D bounds the
  per-cycle path's.
- **Replies under a parent beyond the horizon are never rescanned**,
  the same limit as [The horizon gap](#the-horizon-gap).
- **A second full of messages is never reported.** When one second
  holds as many history messages as a page (200), no history page
  reads that second completely, so it is in no reported range and a
  delete inside it is missed.
- **A page with more to read but nothing in bounds ends the history
  pass.** When a history page says Slack has more (`has_more` true, or
  a `next_cursor`) but returns no message inside the page's bounds,
  the rescan's history pass ends with no presence report for the part
  not yet read, so a delete there is missed until the next rescan
  reads it again. Ranges reported by earlier pages still stand, and
  the thread pass still runs.

Nothing is ever deleted wrongly.

### The older band: the Q32 fallback

When D is below the horizon, each cycle's pass re-reads only the
newest D, and the rest of the horizon, the **older band**, is re-read
the same way once per `rescan_period`
([`slackconn/band.go`](../../internal/ingest/slack/slackconn/band.go)).
**Lag gives way, never coverage**: lowering D makes each cycle cheaper,
every thread inside the horizon stays followed, and only the latency
for a thread older than D changes, from one cycle to one rescan
period plus one cycle.

| A new reply to an already-fetched parent | Becomes findable |
|---|---|
| inside D | within one `cycle_interval` (the pass) |
| between D and the horizon | within one `rescan_period` plus one `cycle_interval`, about 17 minutes at the defaults (the band) |
| beyond the horizon | never, unless it is also sent to the channel ([The horizon gap](#the-horizon-gap)) |

- **Inert by default.** D defaults to the horizon, so there is no band
  and no extra request until an operator lowers D; D never exceeds the
  horizon ([Configuration](#configuration)). A band left in a cursor
  written under a shorter D is dropped at the next pass once D equals
  the horizon.
- **What it re-reads.** History between the start of the horizon and
  the start of D, both exclusive and measured when the band began,
  newest first, paged like every walk
  ([Channel history](#channel-history-the-walk)); then the replies of
  every parent there whose `latest_reply` moved past its thread mark,
  or that has replies and no mark (a message that gained its first
  reply after it was fetched). A parent whose `latest_reply` has not
  moved costs no `conversations.replies` request. Its history paging
  ends as the rescan's does: when Slack reports no more by both
  `has_more` and `next_cursor`, or on a page with more to read and no
  message inside its bounds.
- **What it emits.** Only messages recall has not fetched, by the
  pass's emission rule ([Each later cycle](#each-later-cycle-the-newest-d)):
  a history page emits nothing, because the pass before it has read
  back to the high-water mark, and a thread step emits the replies
  newer than the mark and moves the mark after they are stored
  ([Thread state: the mark](#thread-state-the-mark)). It sends no
  presence report and does not look for edits, so edits and deletes
  are the trailing rescan's, inside `rescan_window`. It re-delivers a
  fetched message in two cases only: a reply also sent to the channel
  under a root in the band, which the pass emitted without moving the
  root's mark, comes again with its thread; and a resumed band
  re-fetches threads below the current horizon (next bullet). Core
  takes such a copy as `unchanged`: no edit work and no change to the
  fetched count (an edit made since is applied as an edit).
- **When it runs.** On the trailing rescan's per-conversation schedule
  ([The trailing rescan](#the-trailing-rescan)): it starts with each
  due rescan, after the conversation's steady-state pass, and its steps
  run before the rescan's. Never during backfill. Serve always runs the
  rescan, so every served instance with D below the horizon re-reads
  its band. Rationale for the order: when D is shorter than
  `rescan_window`, the rescan re-delivers a new reply in the band but
  moves no mark, so a band run after it would fetch that reply again;
  run first, the band moves the mark.
- **A failed step resumes, with its bounds.** A step that fails (an
  error, Slack's `ratelimited`, an auth failure, a gate refusal, a page
  core could not store) leaves the stored cursor unchanged; the band
  resumes in the next cycle after that cycle's pass, whatever the
  schedule says, and keeps the bounds it began with, so it may read
  below the current horizon: by one cycle or so, or, after a restart
  that follows downtime, by as much as the downtime (at most the
  horizon minus D). That cycle's pass has already pruned the marks of
  the parents there, so the band re-fetches their whole threads and
  stores marks that the next pass prunes again; the replies are
  re-deliveries core takes as `unchanged`. The runner's per-conversation
  isolation keeps the failure to that conversation (§1d).
- **Its cost is counted.** Every request goes through the counted,
  paced client and appears in the per-method counts
  ([One client, counted and paced](#one-client-counted-and-paced),
  [Request accounting](#request-accounting)).
- **Recall never tunes itself.** Nothing changes D, the horizon or the
  pacing on its own. A configuration whose re-reads exceed the request
  budget still runs, paced to the floor, and blocks nothing; the
  operator measures the fit from the counts. Status shows the horizon
  and D for every caller
  ([Health is durable state](#health-is-durable-state)); there is no
  separate flag for the band.

### Posters and the directory

Poster reports come from `users.info` and `bots.info`
([`slackconn/posters.go`](../../internal/ingest/slack/slackconn/posters.go)).
A native ID starting with `B` is a bot ID and is looked up through
`bots.info`; any other ID is a user ID (`U…`, or `W…` for an
Enterprise Grid user) and is looked up through `users.info`.

- **A user's name follows a fixed precedence:** the profile's display
  name, then the profile's real name, then the top-level real name,
  then the username, skipping empty and whitespace-only values. None
  left means an unknown name. `is_bot` gives the bot flag and
  `deleted` gives gone.
- **A bot ID is reported with the bot's name**, the bot flag true and
  gone from the bot's `deleted`.
- **Only these answers name a poster.** A name embedded in a message
  (its `user_profile`, a mention's label) is never used, because it is
  the name at posting time, not the current one.

**The directory.** The connector keeps, in memory, what `users.info`
and `bots.info` last answered for each ID. The author step and the
render step read it, and look an ID up only when it has no answer for
it. Nothing is persisted: the first cycle after a restart is a full
poster refresh (§1d), which fills it again.

**Refreshes and their cost.** Slack has no method in the connector's
scope that lists a workspace's posters, so a full refresh reports the
posters `recall` already knows (the request's `IDs`, §1.1).

- A **full refresh**, once per `poster_refresh_period` (30 minutes by
  default, §1h), looks every requested ID up again: one `users.info`
  per known user poster and one `bots.info` per known `B…` poster. It
  is the only path by which a rename reaches `recall`, and a rename
  shows from that refresh on. Its lookups are paced at the methods'
  tier floors ([One client, counted and paced](#one-client-counted-and-paced)),
  so a large refresh stretches its cycle rather than exceeding them.
- An **observed refresh** answers from the directory and looks up only
  the IDs it has no answer for. At steady state a lookup is therefore
  made only for an ID new to the directory.

**Failed lookups.** Two kinds of failure are told apart:

- **The source says nothing about this ID**: `user_not_found`,
  `bot_not_found`, or an answer that does not decode or names another
  ID. The lookup has failed. A user ID is omitted from the reports,
  never given a made-up name or flag. A bot ID (`B…`) is still
  reported, with the bot flag true, no name and gone unknown: the `B`
  prefix is Slack's own type tag, so the bot flag comes from the
  source, and an empty name and unknown gone leave the stored values
  as they were. Any earlier directory answer stays for the author and
  render steps. It is not looked up again in the
  same cycle, so a failing ID costs at most one request per cycle; the
  next cycle may try again.
- **The lookup got no answer at all**: the token refused (`auth`),
  Slack or the network failing (`source_unavailable`), Slack's
  `ratelimited` code in an otherwise successful answer
  (`rate_limited`), or the call cut short by cancellation. The whole
  `Posters` call fails with that error at the first such lookup,
  without trying the rest, which would fail the same way and spend
  budget. The runner applies none of the reports, keeps the observed
  posters and does not count the refresh, so the refresh, a full one
  included, runs again next cycle ([Errors and
  isolation](#errors-and-isolation)). Answers received before the
  failure stay in the directory, so the author and render steps use
  them at once.

An HTTP 429 is not a failed lookup: the client waits out its
`Retry-After` and retries, so the lookup succeeds and the refresh
counts, though the instance shows as rate limited
([One client, counted and paced](#one-client-counted-and-paced)).

### Attribution and the author name

Each message's author is resolved when the message is mapped
([`slackconn/mapping.go`](../../internal/ingest/slack/slackconn/mapping.go)):

- **`user` set:** the author is that user, even when `bot_id` is set
  too (an app posting for a user). `bots.info` is not called.
- **Only `bot_id`:** the bot is looked up through `bots.info`, once
  per bot ID while the directory holds it. When Slack reports a user
  for the bot, the author is that user. Otherwise the author is the
  bot ID itself, poster `<instance>:B…`, which a poster report gives
  the bot flag true. When the bot lookup fails (`bot_not_found`), the
  author is still the bot ID, with no name; its poster report still
  gives the bot flag true, and gone stays unknown until `bots.info`
  answers.
- **Neither:** the author is the fixed native ID `unattributed`
  (`slackconn.UnattributedAuthor`), poster `<instance>:unattributed`.
  Such a message is not on the skip list, so it is emitted, stored and
  counted in the fetched count like any other, and it never fails its
  conversation. That poster is never looked up and never reported, so
  it has no name and unknown flags. Slack IDs are upper case, so it
  cannot collide with a real user or bot. Visibility is decided by
  membership, not authorship, so it grants no access.

**The author name at ingest** is the author's current name in the
directory when the connector emits the message, looked up first when
the directory has no answer. A backfilled message therefore carries
the name at backfill time, never the profile embedded in the old
message ([Honest limits](#honest-limits)). When the lookup fails, the
name is absent, never a raw ID. Like every author name, it accrues
but never sets the current name (§1e).

A lookup that gets no answer at all (the second kind above) fails the
conversation's step instead: the cursor does not move and the page is
fetched again in a later cycle. A stored author never changes, and a
stored rendering changes only with the raw text, so storing a guessed
author or a raw ID because of an outage would last.

### Membership from conversations.members

Each included channel's membership is read every cycle with
`conversations.members`
([`slackconn/membership.go`](../../internal/ingest/slack/slackconn/membership.go)):

- **Paged to the end, reported complete.** The connector asks for 200
  members a page and follows Slack's paging cursor until it is empty.
  The paging cursor is used only within that read and never stored.
  Each member is reported once, in Slack's order, and the report is
  complete: anyone not listed is not a member ([Membership](#membership)).
- **A failure on any page reports nothing.** A failed page, or a
  paging cursor that repeats (`malformed_source`), returns the zero
  report with the error. The runner records a failed snapshot attempt
  with its class and leaves the rows unchanged; a partial member list
  is never reported, complete or not.
- **Cost.** One request per 200 members of each included channel per
  cycle. An included DM costs none: its members are its two parties
  ([Which DMs are included](#which-dms-are-included)).

### Mentions

Slack writes a user mention as `<@U…>` or `<@U…|label>` (`W…` IDs
too), where the label is the name Slack showed when the message was
written
([`slackconn/mentions.go`](../../internal/ingest/slack/slackconn/mentions.go)).

- **Mentioned IDs are recorded from the raw text.** They are parsed
  when the message is mapped and travel in `MentionIDs`, so core
  records each mentioned poster on the item ([Item
  metadata](#item-metadata)) whether or not its mention renders.
- **Rendered before storage.** The connector implements the
  contract's render step (§1.1). It replaces each user mention with
  `@<current name>` from the directory, looking up a user the
  directory has no answer for through `users.info` before it returns,
  so a first-seen user's name is in the text when it is stored.
- **Only a failed lookup leaves the raw ID.** A mention whose user has
  no name (a failed lookup, or no name at all) keeps its raw text,
  label included. The label is a historical name and is never used.
  A lookup that gets no answer at all fails the message's conversation
  step instead, as for the author.
- **Everything else is left as it is:** channel links (`<#C…>`),
  special mentions (`<!here>`, `<!subteam^…>`), bot mentions
  (`<@B…>`) and the rest of the text. A message with no user mention
  renders to nothing, and core stores its raw text.
- **A rename is never an edit.** The render step runs only for a
  message that is new or whose raw text changed, and edits are
  decided on the raw text's hash
  ([Connector edit detection](#connector-edit-detection)). Renaming a
  mentioned poster therefore causes no edit, no re-render and no
  lookup; the stored text keeps the name at rendering time, while the
  poster's names accrue as usual (§1e).
- **Re-rendered only when the raw text changes.** A source edit
  renders the message again, with the names current then, and retries
  any mention left raw. The per-cycle path never re-delivers a fetched
  message ([Each later cycle](#each-later-cycle-the-newest-d)), so such
  an edit reaches the render step through the trailing rescan
  ([The trailing rescan](#the-trailing-rescan)), while the message is
  inside `rescan_window`. The older band can also, rarely, re-deliver a
  fetched reply, and an edit made since is applied as an edit
  ([The older band](#the-older-band-the-q32-fallback), D75). A mention
  left raw in a message that is never edited stays raw.

### The base-URL override

`RECALL_CONNECTOR_BASE_URL` (`config.ConnectorBaseURLEnvVar`) points
every web-API connector of a serve at another base URL. It is a test
seam and the only way a served instance reaches a fake source.

- **Loopback only.** The value must be an `http` URL whose host is a
  loopback IP literal (`127.0.0.0/8` or `::1`; a name such as
  `localhost` is refused because it resolves through the host's
  configuration), with no user information, query or fragment. Any
  other value makes serve refuse to start, in every mode, with a fixed
  message that names the variable and never the value. Unset or empty
  means the production URL.
- **Read once, by serve.** Serve resolves it at start, before the
  store opens, and passes it to the scheduler. No connector or runner
  package reads it.
- **Never in production.** The supervisor's serve allowlist does not
  include it, so a supervised serve always calls the production URL.
  testkit strips it from every inherited test environment and sets it
  only when a test hands serve a fake.

Rationale: a set variable can only ever reach a process on the same
host, and the production paths cannot carry it, so the seam cannot
redirect a deployed token.

---

## 2. Why Socket Mode (legacy Slack tail)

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
3. **Read-only by construction.** The legacy app carries no
   interactivity block, no user scopes, no DM/MPDM scopes (see the
   header comments of `slack-app-manifest.yml`), so the legacy tail
   never sees a DM; the connector's DMs follow their own rule
   ([Which DMs are included](#which-dms-are-included)). Coupled with the outbound-only transport, there is no
   surface Slack can reach to make `recall` write anything back.

The Socket Mode session is driven by [`slack-go/slack`'s
`socketmode.Client`](https://github.com/slack-go/slack) via a small
seam defined in [`client.go`](../../internal/ingest/slack/client.go):
`SocketConnection` is the interface the supervised tail runs against,
and `SocketFactory` is how the supervisor gets a fresh connection for
the first connect and each supervisor reconnect; slack-go's own
redials stay inside one connection (§4.1). Production wires the real
`socketmode.Client`; tests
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

## 3. Event classification and permalink construction (legacy Slack tail)

The tail receives raw `socketmode.Event` envelopes. `Classify` in
[`event.go`](../../internal/ingest/slack/event.go) is a pure function
of `(socketmode.Event, Permalinker)` that returns one of four
outcomes. The DM/MPDM drop below is the legacy tail's; the connector's
DMs follow [Which DMs are included](#which-dms-are-included).

| Class          | Meaning                                                  | Dispatch                                          |
| -------------- | -------------------------------------------------------- | ------------------------------------------------- |
| `ClassIgnore`  | Not a message; skipped subtype; DM/MPDM (legacy tail); empty content. | Drop silently.                                    |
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

## 4. Gap repair — the full sequence (legacy Slack tail)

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
OnConnect hook on that false→true transition only, so once per
successful connect. It resets the flag to false on
`EventTypeConnecting`, which slack-go emits before every dial, and on
the disconnect and error events. The tail reconnects in two ways, and
the `Connecting` reset is what makes the second fire the hook:

- **Supervisor reconnect.** The connection's `RunContext` returns, or
  an upgrade-window pause (§7.2) ends it; the supervisor clears the
  flag and dials a new `SocketConnection`, which gets a new connection
  context.
- **slack-go redial.** slack-go (v0.29.0) reconnects on its own inside
  one `RunContext`, on the same connection context, after a Slack
  `disconnect` request (Slack refreshes Socket Mode connections every
  few hours), a ping timeout or an unexpected close, and retries a
  failed dial with its own backoff. For such a redial it emits only
  `Connecting` and then `Connected`: it consumes Slack's `disconnect`
  request itself, so `EventTypeDisconnect` never reaches the tail, and
  only the `Connecting` reset clears the flag before the `Connected`.

A failed dial emits `Connecting` and then `ConnectionError`, never
`Connected`, so it fires nothing, and the retry that connects fires
the hook once. What `TailConnected` reads while slack-go redials is in
§5. So every successful connect fires repair:

- First `recall serve` start after downtime → connect → repair fires.
- Slack connection refresh, ping timeout or network drop → slack-go
  redials, after its backoff if a dial fails → repair fires again.
- E15 upgrade window: `Tail.Disconnect()` pauses the tail without
  process exit; `Tail.Reconnect()` (or the natural end of the window)
  resumes it; the following connect fires repair again. (See §7.)

### 4.2 High-water marks

Progress is tracked per-channel in a `MarkStore` (production wires
`*backfill.Marks`, shared with the E12 cold-start backfill so there
is ONE HWM file, ONE staging directory, and one operator surface).
The repairer needs three operations from it (the `MarkStore`
interface in [`gaprepair.go`](../../internal/ingest/slack/gaprepair.go)):
`Get` a channel's mark, `Set` a channel's mark, and `Snapshot` every
channel's mark.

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
[Connector edit detection](#connector-edit-detection) in §1d).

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

1. `OnConnect` clears `gapComplete`, since the gap before this
   connect is not repaired yet. With no pass running it sets
   `repairing = true` and starts the repair goroutine on the
   connection context it received (§4.1); with a pass running it
   records a pending reconnect instead (see *A pass across reconnects*
   below).
2. `Run` drains `tail.Events()`: while a pass is running, or while
   earlier events are still buffered, events are appended to an
   in-memory slice under `mu`; otherwise they are dispatched
   immediately via `Dispatcher.DispatchEvent`.
3. Once a pass's repair step has ended, whether or not it repaired
   every channel, and even when the eligible channels could not be
   listed, `finishRepair` drains the buffered slice **in arrival
   order**, one event at a time, through `DispatchEvent` (events
   buffered meanwhile join the drain), then, with the buffer empty,
   clears `repairing` — under the SAME mutex the `Run` append side
   uses. That interlock is what keeps a late-arriving live event from
   being dispatched before an earlier-arriving buffered event. The repair
   step's outcome decides only `gapComplete` (step 4). Each drained
   event is dispatched detached from the connection context's
   cancellation and bounded by `drainDispatchTimeout` (10 s), on a
   live connection as on a closing one; a dispatch that runs out the
   10 s fails like any dispatch error: it is logged and not retried
   (§4.8 lists what that loses).
4. `gapComplete` flips true iff every eligible channel repaired
   successfully (or no channel was eligible) AND the buffered live
   events have all been dispatched AND the pass's connection context
   is still live with no reconnect pending. `finishRepair` sets it in
   the same locked step that clears `repairing`, once the buffer is
   empty, so `GapRepairComplete` never reads true while a buffered
   event is still on its way to the sink, and a following
   `OnConnect` (which takes the same lock) cannot be overwritten by
   a late success. So it reads true only after a pass that started
   after the latest connect has repaired every channel and drained
   the buffer. A single per-channel failure leaves it false so the
   composite health signal (§5) stays red until a later reconnect's
   repair succeeds cleanly.

Per-channel failures do NOT abort the pass: the failing channel is
logged, its HWM is left untouched, and the pass proceeds to the next
channel. This matches the "GapRepairComplete stays false while any
channel remains failed" rule.

**A pass across reconnects.** A pass runs on the context `OnConnect`
received: the context of the tail's current `SocketConnection`.
Shutdown and a supervisor reconnect cancel it; a slack-go redial does
not, and fires `OnConnect` again with the same, still-live context
(§4.1). So a pass learns of a reconnect from the pending reconnect
below, never from its context alone. One repair goroutine runs at a
time, and a pass ends in one of three ways, decided under `mu` once
its repair step has ended and before each drained event, never during
a dispatch. So a reconnect or close during the drain does not cut
short the event in flight: it finishes, or runs out the 10 s and fails
(step 3), and then the pass ends as below.

- **A reconnect arrives during the pass**, in its repair or its
  drain. `OnConnect` records the context it received as the pending
  reconnect (after a slack-go redial, the context the pass already
  runs on); a later one replaces it. The running pass never marks
  success while a reconnect is pending: on finding one at
  either check, it hands over to a fresh pass on that context, run by
  the same goroutine. `repairing` stays set and the undrained buffer
  stays in place, so the fresh pass drains it, in arrival order, once
  its repair step for the new gap has ended. One fresh pass covers
  every reconnect recorded meanwhile, since every pass fetches every
  channel from its stored HWM.
- **The connection is gone and no reconnect is pending**: its
  context is cancelled, by a supervisor reconnect that has not
  connected yet or by shutdown. The pass clears `repairing`, so the
  next `OnConnect` starts a fresh pass, and does
  not mark success, even when the event in dispatch as the
  connection closed was the last one buffered: the closed connection
  opened a gap no pass has fetched yet. It keeps the rest of the
  buffer: `Run` queues later events behind it, and the next pass
  drains all of it once its repair step has ended. On shutdown no
  next pass comes, so the events not yet popped are discarded with
  the process; the next serve start's first pass refetches the new
  messages among them from the stored HWMs, which live dispatch
  never advances.
- **The pass is done**: its connection context is live, no reconnect
  is pending and the buffer is empty. A pass can end this way while
  slack-go redials, since a redial leaves the context live:
  `TailConnected` reads false until the redial connects, and the
  redial's `OnConnect` then clears `gapComplete` and starts the pass
  that covers the new gap.

Rationale: a pass that ignored a reconnect could report the gap
repaired although the reconnect's gap was never fetched, and a pass
that left `repairing` set when its connection closed would buffer
every later live event and never let another pass start. The buffer
is kept rather than dropped because gap repair cannot recover an
edit or delete of a message older than the HWM (§4.8); what the
buffer still loses is listed there. A drained dispatch is detached
from the connection's cancellation because on a cancelled context
its channel lookup or store write fails, losing the event all the
same. Its 10 s bound, the one serve puts on a single Slack Web API
call (`SlackWorkspaceProbeTimeout`, D1 in §3), keeps a hung call from
holding up the drain, a hand-over or the shutdown wait (§5) for
longer.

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

The same holds for a live edit or delete of such a message that was
buffered during a pass (§4.7) and never applied: one whose drained
dispatch ran out the 10 s bound, or one still buffered at shutdown.
A new message in either case is refetched by a later pass.

**A buffered event can undo a change made during a reconnect gap.**
Events buffered before a reconnect are dispatched only after the
next pass has fetched the newer history of that reconnect's gap. An
edit carries only the new text, with no version to compare, so a
buffered edit overwrites a later edit made during the gap, and a
buffered new message is stored although it was deleted during the
gap. Once that pass has repaired the channel, its HWM is past the
message, and gap repair never fetches below the HWM, so no later
pass corrects it.

**The live-event buffer has no bound.** Live events stay in memory
from the start of a pass until a pass whose repair step has ended
drains them, which it does only while its connection is live and no
reconnect is pending. A long pass grows the buffer with the live
event rate, and a connection that keeps reconnecting before any pass
has emptied it grows it without limit.

---

## 5. Health signals of the legacy Slack tail (D5)

This section is about the legacy tail: its health signals and, last,
how serve stops it and the other store writers outside the runtime
before the store closes. Connector health and when the tail signal
applies are in §1j.

**Design decision D5.** The ingester package exposes exactly two
independent booleans plus their composite, and NOTHING else. See
[`health.go`](../../internal/ingest/slack/health.go): the
`HealthSignals` interface has `TailConnected`, `GapRepairComplete`,
and `IngestHealthy`, which is true exactly when both are.

`Tail.TailConnected` is backed by an `atomic.Bool` flipped in
`observeEvent`. `GapRepairer.GapRepairComplete` is likewise atomic.
Both are lock-free reads on the hot polling path.

`TailConnected` is false from each dial's `EventTypeConnecting`,
slack-go's own redials included (§4.1), until that dial's
`EventTypeConnected`, after a disconnect or error event, and once a
connection's `RunContext` has returned. `GapRepairComplete` reports on
the most recent connect, so a drop does not clear it; the next
connect's `OnConnect` does (§4.7). `IngestHealthy` is therefore false,
through `TailConnected`, from the moment slack-go reports a drop (its
`Connecting` or an error event), and stays false until a pass that
started after the reconnect has completed. slack-go reports a ping
timeout only on its 30 s ping check, once Slack's last WebSocket ping
is over 30 s old, so after a silent drop status can read healthy for
up to about a minute after that last ping.

E14 is the consumer. E14 aggregates signals across sources,
renders human-facing reason strings, and decides when a transition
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

### Serve posture: the store closes after its writers stop

The legacy tail's store writes come from its dispatch consumer
(`GapRepairer.Run`) and any gap-repair pass; `Tail.Run` writes
nothing itself but feeds both, through the events channel and
`OnConnect`. On the upgrade path the upgrade engine (`upgrade.Run`)
writes into the store too. None of these goroutines is a runtime
worker, so `Runtime.Close` does not stop them. Serve stops them
first, with one teardown (`runtimeTeardown` in
[`serve.go`](../../cmd/recall/serve.go)) that is the same on every
exit: a signal, a terminal tail error, a failed upgrade, the host
returning on its own, or a startup error.

1. Cancel the run context.
2. Wait for the tail and, on the upgrade path, the upgrade engine to
   return.
3. Close the runtime: its workers stop (the connector scheduler
   first, §1j), then the store closes.

The tail counts as returned only once `Tail.Run`, the dispatch
consumer and any repair pass have all returned. `startSlackTail`'s
done channel closes after `Tail.Run` returns, then the dispatch
consumer (it stops when `Tail.Run` closes the events channel, after
finishing the event in hand), then any repair pass in flight
(`GapRepairer.Wait`). `Wait` is called only
after `Tail.Run` has returned: `OnConnect` fires only inside `Run`,
so no repair goroutine starts and no reconnect is recorded during the
wait. A pass handed over to an earlier reconnect (§4.7) runs on the
goroutine `Wait` already covers, and stops early like any pass on a
closed connection, since `Tail.Run` cancels every connection context
before it returns. A pass in its drain first finishes the buffered
event in hand, within the drain's 10 s dispatch bound (§4.7), well
inside the 30 s shutdown grace below. A terminal tail error reaches
serve before this wait, so serve still sees it at once.

The wait is bounded by the shutdown grace (30 s). After a signal the
drain and the wait share one grace; a second signal ends the drain
but not the wait. A writer still running when the grace runs out is
left behind and the store closes anyway, so a wedged writer cannot
hold the process. Serve names the writers left behind in one stderr
line, in the order they were tracked:

```
recall serve: <names> still running at shutdown grace; closing store anyway
```

`<names>` is `Slack tail`, `upgrade engine` or
`Slack tail and upgrade engine`. The line is written on every exit
that leaves a writer behind, so it is the one report of it when
another error decides the exit. Serve then exits non-zero, with
`graceful shutdown exceeded <grace>; forcing exit` unless something
else already explains the exit (an upgrade failure, a terminal tail
error, a host error, a second signal or a startup error). An upgrade
cut short this way resumes at the next start
([Resume after interrupt](../operator/upgrade-and-availability.md#resume-after-interrupt)).

Rationale: a store write that races the close fails with a
closed-database error instead of ending on the cancellation, and a
writer left running past the close breaks the shutdown contract.

---

## 6. Reuse of the dispatch pipeline (legacy Slack tail)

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

## 7. The upgrade window

During a model-upgrade window (E15) the ingest gate refuses message
ingestion. Connector instances and the legacy Slack tail meet it
differently. What opens and closes the window (startup routing and the
upgrade engine) is in [model-upgrade.md](model-upgrade.md).

Pending chunk and embed work waits through the window too: the chunk and
embed workers claim nothing while it is open. Rows queued before it, or
by an item stored during it, drain after the flip under the new model,
or after a cancel under the unchanged one, with no restart
([Ordinary vector writes during the window](model-upgrade.md#ordinary-vector-writes-during-the-window)).

### 7.1 Connector instances

- **Messages are gated.** Every connector message passes through
  `core.IngestSink` and its ingest gate, `core.IngestChecker` (§1d).
  The runner asks the gate (`ConnectorCore.MessageGate`) after the
  membership and poster step. While it refuses, polling and backfill
  do nothing: no page is fetched, no message is stored and no cursor
  moves. If the window opens part-way through a page, core refuses
  the next message before any store read or write, the page's cursor
  is not stored, and the cycle emits no more messages. A presence
  report is gated the same way, so no delete is derived from it during
  the window ([Presence-derived deletes](#presence-derived-deletes)).
- **Catch-up afterwards comes from the cursors.** Once the window
  ends, the next cycles resume from the stored cursors. A page cut
  short by the window is fetched again, and idempotent re-delivery
  makes that harmless.
- **A refusal is not a failure.** It is not an error class and does
  not change health.
- **Membership and poster refresh continue.** They are not gated, so
  they run in every cycle during the window, and a long upgrade never
  by itself makes membership or names stale.
- **Ingestion needs no sidecar.** The gate refuses only during an
  upgrade window. With the chunker or the embedder down, connector
  messages are still stored, and their chunk and embed pending work
  waits until the sidecar returns.

### 7.2 The legacy Slack tail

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
that is a full teardown, not a pause
([The store closes after its writers stop](#serve-posture-the-store-closes-after-its-writers-stop)).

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
| D4   | Live events are BUFFERED during a repair pass and DRAINED in arrival order once a pass's repair step has ended, whether or not every channel repaired, under a mutex that also gates the `repairing` flag. | Prevents `ClassNew` (from reconciler) racing a live `ClassEdit` on the same external ID.            |
| D5   | The ingester exposes `TailConnected`, `GapRepairComplete`, and their `&&` composite — nothing more. E14 owns aggregation and rendering. | Signals-only keeps E13 stable; E14 builds whatever operator surface it wants without re-touching E13. |
| D6   | Connectors report only the present (messages, poster reports, conversation descriptors, membership reports); the contract has no history fields, and `recall` records observation times itself (§1.3). | History rules are written and tested once in core; connectors stay stateless and cannot invent history. |
| D7   | Connectors are pulled by one generic runner (`internal/connector`); scheduling, backfill, cursors, catch-up, idempotency, edit detection and health live in core (§1d). | Every source behaves the same; a new connector implements only reading its source. |
| D8   | The runner and every package under `internal/ingest` import nothing from `internal/store`; the runner reads no file or environment variable and no binding may import it (§1.6). | Persistence stays behind core; settings come from the caller; request paths cannot drive cycles. Enforced by structural tests. |
| D9   | Cycle order: membership and poster refresh, then polling, then backfill within a clock-time budget (§1d). | Membership and names stay fresh and live conversations stay live however much backfill remains. |
| D10  | Backfill and polling share one fetch path and one durable cursor per conversation, stored only after the page's messages are stored (§1d). | Catch-up after any outage resumes from the cursor; re-fetched pages are harmless because re-delivery is idempotent. |
| D11  | Connector edits are decided on a persisted SHA-256 of the raw source text, not the searchable text (§1d). | Only a real source change is an edit; the raw text is not stored, so its hash must be. |
| D12  | Connector failures use a closed six-class set; a per-conversation failure stays with that conversation and an instance's failure never reaches another (§1.4, §1d). | Health and status can name every failure generically; one bad conversation or source never stops the rest. |
| D13  | Membership and poster refresh bypass the ingest gate; messages do not (§7.1). | A long upgrade window never by itself makes membership or names stale. |
| D14  | Only poster reports set a poster's current name; author names at ingest only accrue (§1e). | Backfilling old messages can never flip a current name. |
| D15  | Name order comes from a durable observation sequence, not timestamps (§1e). | A→B→A within one second still leaves A current and ordered after B. |
| D16  | One name normalization package, `internal/namenorm`, provides both the compare form and the lookup form (§1e). | Stored names and queries cannot drift apart. |
| D17  | Posters are never merged by name; each has exactly one linked identity, its own ID (§1e). | Names are not identities; any number of posters may share one. |
| D18  | After any applied membership report, complete or not, only the listed members are current; rows are never deleted. A failed read with no report changes no row; a read that fails part-way applies the rows it read and still records the attempt as failed, without advancing the last successful snapshot time (§1e). | A current row always means "listed by the most recent report applied"; leavers stay on record; a failure with no report never clears membership, and rows read before a failure are not lost. |
| D19  | A connector may report which posters changed (`ingest.PosterChangeReporter`); the runner adds them to every non-full poster refresh, and `Posters` may report one poster once per recorded state, in order (§1.1, §1d). | A source that restates posters gets renames and flag changes recorded every cycle, intermediate names included, without waiting for a full refresh. |
| D20  | The JSONL connector keeps its view in memory and its position as a byte offset with a fingerprint of the content before it; it rebuilds the view from the whole file on start and on a shrink or replacement, and relies on stored cursors and idempotent re-delivery to emit nothing twice (§1f). | Restarts and rewrites never lose posters or membership and never duplicate items, with no connector state outside the core's cursors. |
| D21  | A malformed JSONL record is a part-way failure: records before it are applied, nothing at or after it is, snapshots are recorded as errors and health carries the 1-based line; a conversation listed before a re-read from the start that the failed read did not reach is carried (still included, no membership report, `Fetch` fails) until a successful read; header problems fail `StartCycle` and apply nothing (§1f). | Valid history is not held hostage to one bad line, a bad line never by itself drops a conversation the connector already includes, the failure stays visible until the file is fixed, and an unknown format is never half-read. |
| D22  | Connector items carry a fixed set of source-neutral metadata keys, written at creation with absent values omitted (a late-root re-key later adds only the thread key); the canonical list is in `surfaces.md`, and `mentions` is the only key `--filter` matches element by element (§1g). | Later surfaces filter and display by conversation, thread and mention without knowing the source; legacy items keep their own keys and matching. |
| D23  | A thread key is the root's native message ID: a reply gets its root's ID, a root its own, anything else none; a message becomes a root when stored items already carry its ID, whatever the timestamps (§1g). | Keys are the same whatever order a root and its replies arrive in. |
| D24  | Whichever of a root and its first stored reply arrives second dissolves the other's chunks in its own insert transaction; a late root's key is recorded without touching its text, FTS row, annotations or item embedding, and is not an edit; the re-chunk applies the normal boundary signals, so root and replies share a chunk only when no uncovered item outside the thread sits between them and no time gap separates them (§1a, §1g). | Threads regroup without re-embedding unchanged text or writing a false edit; a re-delivered reply re-keys nothing. |
| D25  | A chunk already written is never reopened by a later reply (§1a, §1g). | Same covered-items rule as every chunk; a thread's late replies chunk after it rather than rewriting settled chunks. |
| D26  | The chunker's thread wall compares thread keys for connector items (marked by `conversation_kind`) and `thread_ts` for legacy items; a mixed pair always walls (§1a). | Connector threads chunk the way Slack threads do; legacy items keep their `thread_ts` grouping. |
| D27  | `connectors.yaml` is read at start by serve and on each invocation by a one-shot CLI command, through one loader and one path helper in `internal/config`; nothing watches it (§1h). | Serve and the CLI apply the same rules; a running serve never changes its instances under itself. |
| D28  | Once the database holds instance data (connector items, posters or memberships) for a name, the file must keep an entry for it; retiring means `enabled: false`; the probe is read-only, no-migrate, no-create (§1h). | The name is the stored `source` and the prefix of every poster ID and conversation reference; the check runs before anything is written. |
| D29  | Config errors report one problem by fixed precedence and name the file, problem kind, schema key and line, never a value from the file (§1h). | Errors are safe to show on every surface; the same file always gives the same error. |
| D30  | A state directory is a connector deployment when an instance is configured, enabled or not, or the latch is set; otherwise it is open. `visibility.yaml` decides only a connector deployment's mode (enforced, or disabled by `enforce: false` in a valid file). The legacy Slack tail never counts ([read-path-visibility.md §2a](read-path-visibility.md#2a-deployment-modes-the-latch-and-the-refusal-order)). | A configured multi-poster source never exposes messages before callers can be identified; legacy-only and open directories behave as before. |
| D31  | The latch is set by any recall process that evaluates a valid configuration whose `connectors.yaml` declares an instance (serve at start; one-shot `query`, `annotate`, `status` on every invocation) and is never cleared; `visibility.yaml` never affects it ([read-path-visibility.md §2a](read-path-visibility.md#2a-deployment-modes-the-latch-and-the-refusal-order)). | Removing or emptying the file can never reopen a directory that has been a connector deployment. |
| D32  | A config error (invalid `connectors.yaml` or `visibility.yaml`, a pair that breaks the cross-file rule, or a missing `connectors.yaml` over instance data) never widens access, in every mode: serve refuses to start, CLI `query` and `annotate` refuse for every caller, poster reads keep working, and `status` exits 0 reporting mode `undetermined` and the problem. A missing `visibility.yaml` in a connector deployment refuses every non-admin read with `visibility config missing` (a non-admin annotate gets `admin caller required` first, [read-path-visibility.md §8](read-path-visibility.md#8-annotate)) ([read-path-visibility.md §2a](read-path-visibility.md#2a-deployment-modes-the-latch-and-the-refusal-order)). | An invalid or missing file can only stop access, never open it; status stays usable so the operator can fix it. |
| D33  | Serve evaluates its deployment once, at start, loading `connectors.yaml` and `visibility.yaml` then; edits, deletions and latches set by other processes take effect at the next start. One-shot CLI commands evaluate on every invocation ([read-path-visibility.md §2a](read-path-visibility.md#2a-deployment-modes-the-latch-and-the-refusal-order)). | Matches the read-at-start config model (D27); a running serve never changes its access rules under itself, so deleting `visibility.yaml` can never widen access while it runs. |
| D34  | Message reads and annotate pass one gate first (annotate right after its admin-only check, [read-path-visibility.md §8](read-path-visibility.md#8-annotate)): the config error, then the admin secret (constant-time compare), then `visibility config missing`, then `caller identity missing`, then `caller not recognized`; in disabled mode only the config error applies. A wrong secret refuses exactly like an unknown ID. Refusals are fixed text with no items, counts or `request_id`, are not invocation-log rejections, and run before the availability gate, any embedder call and cursor decode; only a step 3, 4 or 5 refusal of a fresh query writes a `query_log` row, and only while the query log is on ([read-path-visibility.md §2a](read-path-visibility.md#2a-deployment-modes-the-latch-and-the-refusal-order)). | A refusal leaks nothing and looks the same on MCP and the CLI; a refused caller learns nothing from availability, a cursor or the refusal itself about whether admin exists. |
| D35  | Serve runs one loop per enabled instance from the config loaded at start, each in its own goroutine, started only after the ingest gate is bound and stopped first of the runtime's workers on shutdown; disabled instances never run (§1j). | Every message is gated from the first cycle; instances start and stop in a fixed, safe order. |
| D36  | A recovered panic, a connector or runner that cannot be built, or a loop error is logged, and the instance restarts after one `cycle_interval` with a freshly built connector and runner; `RunAll` is not used (§1j). | One instance's failure never reaches another, a failed loop's state is never reused, and a persistent fault retries at the cycle's pace instead of spinning. |
| D37  | Status reads connector health from the durable `connector_health` rows on every call and shows only enabled instances, with no conversation identities; an instance with no row shows its name only, with its configured thread windows and any request counts (§1j). | CLI and MCP status agree for the same state because both read the same durable rows (health from 008, the rate-limited mark and request counts from `connector_rate_limits` and `connector_request_counts` in 013), and every caller may see the block apart from its admin-only request counts (D66). |
| D38  | The ingest path is not operational when an enabled instance is in `auth` error or has had no successful cycle strictly within the last 5 minutes, none recorded included, with no startup grace; backfill alone never counts; existing reasons keep precedence, then the first instance by name, auth before staleness; a failed health read reports `connector health unavailable` (§1j). | The literal SR-14.3 rule keeps the verdict a pure function of durable state; a fixed reason order makes the same state always give the same reason. |
| D39  | The tail signal is skipped only when at least one instance is configured, enabled or not, and the legacy tail is not configured; a latch-only directory with no tail and a config error keep it (§1j). | A connector-only deployment is not reported broken for a tail it never had; the rule stays literal where the instances are unknown. |
| D40  | The query and ingest refusal gates never read connector health (§1j). | A stale or failing instance is reported, never turned into a refusal of queries, annotates or other instances' messages. |
| D41  | `cycle_interval` in `connectors.yaml` must be less than the effective `membership_max_age` in `visibility.yaml` (15m when unset); the rule applies in every mode, with either file absent at its default, and its error names both files and both keys ([read-path-visibility.md, the cross-file rule](read-path-visibility.md#the-cross-file-rule)). | Membership is refreshed once per cycle, so a healthy instance's membership is never stale between two refreshes. |
| D42  | Disabled mode needs a present, valid `visibility.yaml` saying `enforce: false` in a connector deployment; it writes a fixed warning to stderr at every serve start and every CLI read, and status reports mode `disabled` and `mode_warnings` ([read-path-visibility.md §2a](read-path-visibility.md#2a-deployment-modes-the-latch-and-the-refusal-order)). | Enforcement is turned off only explicitly, never by a missing or invalid file, and the operator is always told it is off. |
| D43  | The Slack connector polls the Web API with a user token from the secrets-file key `token_key` names, re-read at each authentication; the owner comes from `auth.test`; it uses no Socket Mode, no Events API and none of the legacy tail's tokens (§1k). | The pull-driven core and durable cursors give catch-up without a second path, and polling needs only outbound HTTPS and one token. |
| D44  | Every Slack request goes through one client that calls only the tier table's methods, counts every request per method, paces each method to at most its tier floor in any one-minute window and honours `Retry-After` per method; the half-floor steady-state target is measured, not enforced; the tier table in code is the one source of rates (§1k). | Request accounting is exact by construction, and a burst or a 429 on one method waits instead of exceeding Slack's limits or stalling the other methods. |
| D45  | The included channels are exactly the `channels` allowlist, described by `conversations.info` and classified by its kind flags only; an allowlisted DM or group DM is never read through the allowlist, and DMs are included only by the DM rule (D69, §1k). | No channel outside the allowlist is read, and an ID prefix can never misclassify a conversation. |
| D46  | `RECALL_CONNECTOR_BASE_URL` is read once by serve, must be a loopback-IP `http` URL or serve refuses to start, is never passed by the supervisor and is stripped from inherited test environments (§1k). | A test can point a served instance at a fake while no deployed process can be redirected off-host. |
| D47  | Connector items are indexed by (source, scope, thread key) with a partial index derived from the metadata (valid JSON with a thread key only), not a dedicated column (§1c, §1g). | Finding a root's stored replies is one index search, not a scan of the conversation, so a newest-first backfill is not quadratic; non-JSON metadata still inserts and the key has one write path. |
| D48  | The Slack connector reads history as a walk: one `Fetch` is one history page with explicit timestamp bounds or one whole thread; the stored cursor is versioned JSON holding the high-water mark, the walk's bounds and the queued threads, never a Slack paging cursor (§1k). | A restart resumes with no gap and no duplicate; a backfill cycle overruns its budget by at most one thread. |
| D49  | Backfill reads a conversation's full history and fetches every thread's replies, whatever the parent's age (§1k). | Everything Slack still holds is ingested once; the horizon limits only later tracking. |
| D50  | The per-cycle path emits only messages recall has not fetched: top-level messages newer than the high-water mark (with their replies), replies newer than a root's mark for parents inside D whose `latest_reply` moved, and new channel-broadcast replies whose root is before D; it never re-delivers a fetched message, and the trailing rescan is the path that does, to detect edits and deletes (the older band's incidental re-deliveries aside, D75) (§1k). | Edit and delete semantics live in one place, no edit inside D is counted twice, and no cycle hashes D's worth of messages. |
| D51  | A root's mark is the newest reply fetched, skipped replies included, or the parent's `latest_reply` when a fetch read the whole thread (or got `thread_not_found`) and found nothing that new, except when paging stopped early or `latest_reply` is past the request's `latest` bound; kept only for roots inside the horizon, and recorded by the runner with the page's cursor only after the page's messages are stored (§1c, §1k). | A gate refusal or crash never skips a reply, and a thread whose newest reply is skipped, deleted or no longer served is not re-fetched every cycle. |
| D52  | `thread_reread_window` (D) defaults to the effective `thread_horizon` (30 days by default) and never exceeds it (§1k). | At the defaults every thread inside the horizon is followed every cycle; a longer window would read threads whose state is pruned. |
| D53  | After backfill, a new reply to an already-fetched parent older than the horizon is not tracked, and thread state of roots older than the horizon is pruned: the horizon gap, an accepted invariant (§1k). Between D and the horizon, the older band follows such parents (D75). | Slack reports thread activity only on the parent's history entry, so tracking every old thread would mean re-reading full history; D bounds each cycle's reads and the horizon each period's. |
| D54  | The only exclusion from the fetched count is the shared skip predicate in the legacy `mapping.go` (closed skip list and no-content rule); every other fetched message is emitted (§1k). | "Skipped" has one definition for both Slack paths, so fetched equals stored when nothing is lost. |
| D55  | The render step is an optional contract interface (`ingest.MessageRenderer`) that core, not the connector, invokes: only after the ingest gate admits a message, only when it is new or its raw-text hash changed; the hash stays on the raw text; an empty result keeps the default text and an error stores nothing (§1.1, §1d). | Re-deliveries (the trailing rescan's included) can never re-render or turn a rename into an edit, whatever the connector does; sources without derived text are untouched. |
| D56  | Slack mentions are resolved before the message is stored: an unknown user is looked up through `users.info` inside the render step; only a failed lookup leaves the raw mention; a lookup with no answer at all fails the conversation's step so the page is fetched again (§1k). | A stored rendering changes only with the raw text, so an unresolved mention would otherwise stay unsearchable by name; an outage is retried instead of stored. |
| D57  | Slack posters come from `users.info` and `bots.info` into an in-memory directory; a full refresh looks every known poster up again once per `poster_refresh_period` and is the only path for renames; any other lookup is made only for an ID new to the directory; a failed lookup is not repeated within a cycle, and a lookup with no answer at all fails the whole refresh so it is retried next cycle (§1k). | Steady-state cost is bounded by new IDs plus one lookup per known poster per period; an outage never drops posters or counts a refresh that did not happen. |
| D58  | A Slack message's author is its `user` when set, else its bot's user when `bots.info` reports one, else the bot ID; a message with neither is authored by the fixed native ID `unattributed`, stored and counted, never looked up; the author name at ingest is the directory's current name at emission (§1k). | Every non-skipped message is stored and none blocks its conversation; names never come from historical profiles embedded in messages. |
| D59  | Slack membership pages `conversations.members` to the end and reports it complete; a failure on any page reports nothing (§1k). | A complete report is only ever a whole one; a failed read is a failed snapshot attempt and never clears members. |
| D60  | Four optional, source-neutral runner hooks (`Reauthenticator`, `RateLimitObserver`, `ConditionReporter`, `RequestCounter`) carry re-authentication, rate limits, non-failing conditions and request counts; `EndCycle` stays instance-wide (§1.1). | Generic code learns about a source's credentials, limits and accounting without naming the source, and a connector without a hook behaves as before. |
| D61  | After any `auth` failure the runner stops the cycle, calls no cycle method while it waits, and retries at most once every 5 minutes on the core clock (through `Reauthenticate`, else a full cycle), resuming at once from the stored cursors on success; a failed retry of any class keeps the pace and shows its class (§1d). | A revoked or expired token heals itself without a restart, never hammers the source, keeps stored data queryable and loses or duplicates nothing. |
| D62  | Health state precedence is instance-wide failure, then `backfilling`, then cycle condition, then `rate_limited`, then `ok`; under `backfilling` an outranked condition's detail is still stored as the health detail, and the rate-limited flag is stored beside the state and always shown (§1d). | SR-14.3: while any of an instance's conversations is backfilling, the instance reports `backfilling`. The condition is kept and becomes the state once no conversation is backfilling, a transient limit never hides a persistent condition, and the limit stays visible under any state. |
| D63  | The first rate limit of a cycle is written to health at once, retried by the cycle's later reports until one write succeeds, at most once per cycle; the first cycle with no limit clears it (§1d). | Status shows a limit while a long retry wait is in progress, not only after it, with at most one extra health write per cycle. |
| D64  | An unavailable allowlisted conversation is a cycle condition, not a failure: health shows `conversation_unavailable` and the cycle still succeeds (§1d, §1k). | A failure in one conversation never stops the others or makes the ingest path not operational. |
| D65  | Requests are accounted per instance, per method and per UTC minute, never per conversation, in durable rows written at the end of every cycle and at shutdown; the 60-minute sum and busiest minute are computed at read; only a failed store write holds counts back (§1c, §1d). | Both status surfaces agree and survive a restart, figures age without writes, invalid counts never block valid ones, and no conversation's activity is exposed. |
| D66  | Request counts are admin-only in status, removed in core's one admin-only selection; the rate-limited flag, thread horizon and re-read window reach every caller (§1j). | The counts serve the operator's budget measurement; the rest names no conversation and tells every caller how fresh and how complete ingest is. |
| D67  | Deselection is generic: the `included` flag is the latest successful listing; a conversation it omits gets no membership refresh, poll or backfill, keeps every stored row, and resumes from its stored cursor when listed again; a failed listing changes no flag (§1d). | One rule covers a channel removed from an allowlist and a DM that stops qualifying; nothing is lost, and its items become admin-only through the read path's own staleness rule once membership ages out. |
| D68  | A connector that selects from `recall`'s membership data receives a read-only selection view (`ingest.SelectionView`) from the runner each cycle, built by core with the read path's fresh-membership predicate under the effective `membership_max_age` (§1.1). | Connectors never import the store, and a connector's selection and a caller's visible set can never judge freshness differently. |
| D69  | The Slack connector includes a 1:1 DM of the token owner only when its partner is a fresh member of an allowlisted channel or on `dm_bots_add`, then on `dm_bots_only` when set, then has a true bot flag (unknown is not a bot); `users.info` is asked only about partners past the first condition, the stored flag first, once after each full poster refresh, and a selection lookup never creates a poster; any other DM is never listed and leaves no record (§1k). | Bots get their DMs with the owner indexed and visible to the two parties, while a human partner is never looked up and no human, group or bot-to-bot DM is read or recorded. |
| D70  | A connector's operator-list exclusions (`ingest.ListExclusionReporter`; for Slack, the bots `dm_bots_only` leaves out whose DM would otherwise be included) are stored per instance in `connector_list_exclusions` (014) with the cycle's health, replaced only after a successful, recorded listing and cleared when empty; status shows the warning and count to every caller and the poster IDs to admin only (§1c, §1d, §1j, §1k). | The operator learns that a list is hiding bots that would otherwise qualify, durably and identically on both surfaces, without a non-admin caller learning which DMs exist; a failed listing never clears a true warning, and no record is created for a left-out partner. |
| D71  | A connector whose source never states a delete attaches presence reports (`ingest.PresenceReport`) to the page that completes a range: a top-level or one thread's range with the IDs present now, skipped messages left out; core deletes, through the message path's delete and behind the ingest gate, only the instance's items of that conversation and kind whose whole stored second lies inside the range and that the report does not name; the runner applies reports after the page's messages are stored and before its cursor (§1.1, §1d). | The connector still never sees the store or keeps history; an item outside a completely read range is never a candidate, a straddling second is never deleted, and a failed, refused or repeated report deletes nothing wrongly. |
| D72  | The Slack connector's trailing rescan re-reads each included conversation's history over `rescan_window` (7 days by default), and the window's replies of roots inside the horizon whose latest fetched reply is in the window or that its pages found, once per `rescan_period` (15 minutes by default) per conversation, right after a steady-state pass and never during backfill; it re-delivers what it reads for the raw-text hash and reports each completely read range for deletes; its schedule is in memory and its progress in the cursor (§1k). | Edits and deletes inside the window are reflected within about a period plus a cycle, while the request cost stays bounded by the window; a restart only brings a rescan sooner, and an interrupted rescan derives no deletes and is finished later. |
| D73  | Edits and deletes older than `rescan_window`, and replies under parents beyond the horizon, are never picked up; the rescan's ranges end one minute before it began (§1k). | Re-reading all history every period would cost requests without bound; the trailing minute keeps a message posted mid-read out of every reported range, so it is never deleted for being unread. |
| D74  | Status shows each rescanning instance's `rescan_window` and `rescan_period` from its configuration to every caller, and omits them for an instance whose kind runs no rescan (§1j). | Every caller learns how far back edits and deletes are picked up and how soon, without any conversation being named. |
| D75  | With `thread_reread_window` (D) below `thread_horizon`, the Slack connector re-reads the older band, the horizon older than D, once per `rescan_period` on the trailing rescan's per-conversation schedule, before the rescan's own steps: history over the band and the replies of every thread whose `latest_reply` moved past its mark or that has replies and no mark, emitting only unfetched messages and no presence report, save two harmless re-deliveries core takes as unchanged (a reply also sent to the channel that the pass emitted, and the threads a resumed band re-reads below the current horizon, whose marks the next pass prunes again); with D equal to the horizon (the default) there is no band and no extra request; recall never changes D, the horizon or the pacing (§1k). | Lag gives way, never coverage: a lowered D keeps every thread inside the horizon followed, a late reply between D and the horizon findable within a period plus a cycle; band first keeps the rescan's re-delivery the only one, and edits and deletes stay the rescan's alone. |
| D76  | On every exit serve cancels its run context, waits for the legacy tail (`Tail.Run`, its dispatch consumer and any gap-repair pass) and the upgrade engine, then closes the runtime; the wait is bounded by the shutdown grace, and a writer still running then is left behind and named in one stderr line, the store closes anyway and serve exits non-zero (§5). | No store write races the close, and a wedged writer cannot hold the process. |
| D77  | A reconnect during a legacy gap-repair pass is recorded, and the pass hands over to one fresh pass on the latest connection instead of marking `GapRepairComplete`; a pass whose connection context is cancelled (a supervisor reconnect or shutdown) with no reconnect pending ends without success, lets the next connect start a pass, and keeps its undrained live events for that pass; a drained event in dispatch when its connection closes finishes, within a 10 s bound, instead of being cut short (§4.7). | `GapRepairComplete` never reports a gap repaired that was not fetched, a routine reconnect never stops live ingest, and a buffered live edit or delete gap repair could not refetch is not dropped. |
| D78  | The legacy tail resets `TailConnected` on `EventTypeConnecting` as well as on the disconnect and error events, so every successful connect, slack-go's own redials inside one `SocketConnection` included, fires `OnConnect` exactly once, a failed dial fires nothing, and `TailConnected` reads false while slack-go redials (§4.1, §5). | slack-go reports a redial after a Slack `disconnect` request, a ping timeout or an unexpected close only as `Connecting` then `Connected`; a reconnect that skipped `OnConnect` would leave its gap unfetched while status reads ingest healthy. |
