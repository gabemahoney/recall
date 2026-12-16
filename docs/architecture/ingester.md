# Ingester architecture

Scope: how a data source plugs into `recall`. Every operator-configured
source is a **connector instance**, the only operator surface for ingest. The
`testingester` test source loads test and eval corpora by pushing events
(§1.5) and is not an operator surface. Operator setup and Reader credentials
are in the operator guide, [setup.md](../operator/setup.md), and not repeated
here.

This file holds the ingest contract (§1), the upgrade window (§2) and a short
statement of every other section; the detail lives beside it:

| File | Sections |
|------|----------|
| [ingester-chunk-worker.md](ingester-chunk-worker.md) | §1a the chunk worker, §1g thread keys and item metadata |
| [ingester-persistence.md](ingester-persistence.md) | §1b connector identifiers, §1c connector persistence |
| [ingester-core.md](ingester-core.md) | §1d the generic connector core |
| [ingester-posters-jsonl.md](ingester-posters-jsonl.md) | §1e posters, names and membership, §1f the JSONL connector |
| [ingester-serve.md](ingester-serve.md) | §1h connector configuration, §1j connectors in serve |
| [ingester-slack.md](ingester-slack.md) | §1k the Slack connector: access, client, conversations, posters, membership, mentions |
| [ingester-slack-history.md](ingester-slack-history.md) | §1k the Slack connector: messages, history, threads, the trailing rescan, the older band |
| [ingester-decisions.md](ingester-decisions.md) | §3 the design-decision index |

---

## 1. The ingest contract

`recall` has one ingest seam, [`internal/ingest`](../../internal/ingest/ingest.go).
Connectors are **pulled**: they implement `ingest.Connector` and the generic
cycle runner calls them (§1.1 to §1.4). The `testingester` source **pushes**:
it implements `ingest.Ingester` and emits events into a sink (§1.5). Both end
at `core.IngestSink`, and neither knows the store exists (§1.6).

### 1.1 The connector contract

The contract is `ingest.Connector` in
[`internal/ingest/connector.go`](../../internal/ingest/connector.go), whose
type comments are the reference. A connector does not run itself: the cycle
runner (§1d) calls it once per cycle, from one goroutine at a time. It never
sees the store, the sink or the clock, and keeps no history. Its methods, in
cycle order:

| Method | What it returns | A failure affects |
| ------ | --------------- | ----------------- |
| `StartCycle` | Nothing; it prepares the cycle, for example by re-reading the source. | the instance |
| `Conversations` | A descriptor for every conversation the connector currently includes. | the instance |
| `Membership` | One included conversation's membership report. If a failed read returns a usable partial report, its rows are applied and the attempt recorded as failed. A zero report with an error applies no membership rows. See [membership reports](ingester-posters-jsonl.md#membership) and [Slack's complete-list policy](ingester-slack.md#membership). | that conversation |
| `Posters` | Poster reports for a `PosterRequest`. A full refresh sets `All` and lists in `IDs` every poster `recall` knows for the instance, so a connector that cannot list its whole source can still refresh them; otherwise `IDs` lists exactly the posters wanted. Posters the source says do not exist are omitted. A connector that got no answer at all (source unavailable, rate limited, credentials refused) returns that error: the runner applies none of the reports and retries the refresh next cycle. Reports come in observed order, and a poster may be reported once per recorded state (a rename and a rename back); the last is current. | the instance |
| `Fetch` | One page of one conversation from an opaque cursor (empty means the start of history): messages in source order, the cursor after them, and `CaughtUp` (nothing more to fetch now). | that conversation |
| `EndCycle` | Nothing. A failure reports an instance-wide problem found during the cycle that did not stop it, such as a malformed record; it becomes the instance's health (for example `malformed_source`, detail `line 12`). | the instance |
| `ExternalID` | The item external ID composed from a conversation ID and a message ID ([ingester-persistence.md, Connector external IDs](ingester-persistence.md#connector-external-ids)). | that conversation |

**Sources with a usable prefix after a failed read**, such as
[JSONL](ingester-posters-jsonl.md#jsonl-errors), serve that prefix rather than
fail `StartCycle` (which would apply nothing). Their partial membership
reports carry the error; `EndCycle` returns it as the instance's health.
After a failed reread, JSONL also keeps earlier conversations it did not
reach listed, with a zero membership report and failing `Fetch`.
Slack instead follows its [complete Reader-listing policy](ingester-slack.md#which-conversations).

**Optional interfaces.** Each is source-neutral; a connector without one
behaves as described.

- **`ingest.TenantBinder`**: `UseTenantBinder` receives an instance-scoped core
  callback, `func(context.Context, string) (string, error)`, at runner
  construction, before any cycle method or reauthentication. It durably binds
  the first valid native ID and returns the recorded ID on every later valid
  call. The connector passes its call's context, handles errors and checks the
  returned ID before reading that account
  ([ingester-core.md, Tenant binding](ingester-core.md#tenant-binding)).
- **`ingest.ExhaustiveLister`**: `ConversationsExhaustive() bool` reports whether
  this cycle's last successful `Conversations` call listed every conversation
  visible through the instance's source; false before a successful listing
  this cycle. Implementing it is the explicit opt-in contract for
  [Cutover Purge](ingester-core.md#cutover-purge);
  Credential reporting or Tenant binding alone does not opt in. Slack implements
  it using [complete Reader listings](ingester-slack.md#which-conversations).
  The generic [Purge lifetime exception](ingester-persistence.md#lifetimes)
  defines its retention boundary; runner execution belongs to that lifecycle.
- **`ingest.PosterChangeReporter`**: `ChangedPosters` returns the native IDs
  of posters whose state changed since `Posters` last reported them. The
  runner calls it once per cycle, after `Membership`, only when the refresh
  is not full, and adds the IDs to the request. It cannot fail. Without it, a
  changed poster `recall` has not otherwise observed waits for the next full
  refresh.
- **`ingest.ThreadTracker`**: `UseThreadState` is called once when the runner
  is built, handing over core's read-only `ingest.ThreadState`: per-root
  marks (`ingest.ThreadMark`, the latest reply fetched in each thread). The
  connector never writes marks; it returns new ones in
  `FetchResult.ThreadMarks` and may set `FetchResult.PruneThreadsBefore`, and
  the runner records both with the page's cursor
  ([ingester-core.md, Cursors and catch-up](ingester-core.md#cursors-and-catch-up)).
- **`ingest.PresenceReport`** (in `FetchResult.Presence`): for a source that
  never states a delete. A connector that has just read a range of one
  conversation completely may attach a report naming which messages are in
  it now:
  - a top-level range (`ThreadRootID` empty) covers the messages in
    `[From, To]`, both bounds included, that reply to no other message; a
    thread range covers that root's replies in `[From, To]`, the root out. A
    thread the source no longer has is reported with no present ID;
  - `Present` lists every message of the range the connector would emit, so
    a skipped message's stored item is deleted. An ID outside the range, or
    of the other kind, protects nothing and harms nothing;
  - the page carrying a report has read every message of its range, and
    `From` and `To` are the bounds asked of the source, never the time it is
    applied. A range read over several pages goes with the page that
    completes it;
  - core decides the deletes, only inside the range
    ([ingester-core.md, Presence-derived deletes](ingester-core.md#presence-derived-deletes)).
- **`ingest.ConversationSelector`**: for a connector that selects
  conversations from `recall`'s membership data. Each cycle, after
  `StartCycle`, the runner calls `UseSelectionView` with an
  `ingest.SelectionView`, then `Conversations`. The view carries `At` and
  `MaxAge` (the core clock's time and the deployment's
  `membership_max_age`), and every conversation of the instance, included or
  not, with at least one fresh current member, in ascending ID order, each
  member with its native ID and stored bot flag (`FlagUnknown` when no report
  set it). "Fresh current member" is the read path's own predicate
  ([read-path-visibility.md, The visible set](read-path-visibility.md#the-visible-set)): core builds
  the view through `store.InstanceFreshMembers`, which shares one statement
  with `store.FreshCurrentMemberships`, so selection and a caller's visible
  set never judge freshness differently. The view is built before the
  cycle's membership refresh, so it reflects earlier cycles (empty on a fresh
  state's first cycle). Core hands it over because no connector may import
  the store (§1.6).
- **`ingest.MessageRenderer`**: for searchable text derived from raw text
  with the source's help (for example replacing poster references with
  current names). Core, handed it by `core.WithRenderer`, decides when
  `RenderMessage` runs:
  - only for a new or edit message the ingest gate admitted, and only when it
    is new to `recall` or its raw-text hash changed. Unchanged re-deliveries,
    edits or deletes of messages `recall` does not hold, and deletes never
    reach it;
  - the hash stays on the raw text, so a change only the render step would
    see (a referenced poster's rename) is never an edit and never
    re-renders;
  - its text is stored, and sent as an edit's new text, in place of
    `SearchText`; an empty result keeps `SearchText`, else `Text`;
  - an error stores nothing and fails the message's conversation for the
    cycle, so the page is fetched and rendered again later.
- **Runner hooks**, which tell the runner about the source without failing a
  cycle (ingester-core.md:
  [Authentication failures](ingester-core.md#authentication-failures),
  [Rate limits](ingester-core.md#rate-limits),
  [Credential health](ingester-core.md#errors-and-isolation),
  [Request accounting](ingester-core.md#request-accounting)):

| Interface | Method | When the runner calls it | What it is for |
| --------- | ------ | ------------------------ | -------------- |
| `ingest.Reauthenticator` | `Reauthenticate(ctx)` | Instead of a cycle, at most once per auth retry interval, after an `auth` failure | Obtain and check credentials afresh; a failure is an `*ingest.Error` whose detail never carries a credential. Without it, a full cycle is the retry |
| `ingest.RateLimitObserver` | `ObserveRateLimits(report)` | Once, when the runner is built | The connector calls `report` each time the source asks it to slow down, before its own retry or deferral policy. Without it, only a `rate_limited` failure tells the runner |
| `ingest.ConditionReporter` | `CycleCondition()` | Once per cycle, after `EndCycle` | A health condition that is not a failure, such as one configured conversation unavailable; its detail never names a conversation |
| `ingest.ListExclusionReporter` | `ListExcluded()` | After `EndCycle`, only in a cycle whose listing succeeded and was recorded | Native poster IDs of partners an operator list left out of the listing whose conversation would otherwise be included (the list warning). Core replaces the stored warning with them; the IDs never reach health detail or a log |
| `ingest.CredentialReporter` | `CredentialReports() []ingest.CredentialReport` | After the last cycle method or `Reauthenticate`, including failed cycles; never during an auth-only wait | One report per configured Credential, in configuration order; cannot fail and contains no Credential values |
| `ingest.RequestCounter` | `TakeRequestCounts()` | At the end of every cycle, whatever its outcome, and when the loop stops | Requests sent since the last call (Credential configuration name, method, whole UTC minute, count), then forgotten. No conversation or Credential value |

`CredentialReport` carries `Credential` (its configuration name), `State`, and
optional `NativePosterID`, `DuplicateOf` and `NeededScope`. `CredentialState`
has the [nine-state closed set](../reference/status.md#connector-deployment-status):
`ok`, `rate_limited` and `duplicate` are non-Failing; the other six are Failing.
Empty optional fields replace earlier values. Core scopes native poster IDs
before [atomic persistence with health](ingester-persistence.md#credential-tenant-and-purge-schema-022).

Slack implements `CredentialReporter`, `TenantBinder`, `ExhaustiveLister`,
`ThreadTracker`, `MessageRenderer`, `Reauthenticator`, `RateLimitObserver` and
`RequestCounter`. It does not implement `ConversationSelector`,
`ConditionReporter` or `ListExclusionReporter`; those generic facilities remain
available to other connectors. Reader behavior is in
[§1k](ingester-slack.md#1k-the-slack-connector).

The five-minute auth retry interval is defined once as
`ingest.AuthRetryInterval`, used by the generic runner and Slack Readers.

`EndCycle` keeps its meaning: its failure is instance-wide. A condition goes
through `CycleCondition`, so it never stops the cycle counting as successful.

### 1.2 The four outputs

**Messages** (`ingest.Message`): `MessageNew`, `MessageEdit` or
`MessageDelete`.

- A new message is the message as it is now. It requires the conversation's
  native ID, the message's stable native ID, exactly one author's native ID,
  the posted time and `Text`, the raw source text (empty only when the source
  text is). Optional: `SearchText` (empty means `Text`; a render step's text
  replaces it), `SourceRef`, `ThreadRootID` (the root it replies to, or its
  own ID for a root, [ingester-chunk-worker.md, Thread keys](ingester-chunk-worker.md#thread-keys)),
  `MentionIDs` and `AuthorName`, the author's current name as the connector
  knows it.
- An edit carries the conversation ID, the message ID and the new raw text,
  optionally new searchable text and mentions.
- A delete carries only the conversation ID and message ID.

**Poster reports** (`ingest.PosterReport`): the native ID is required. An
empty or whitespace name means unknown, never accrues, and keeps the current
name. `IsBot` and `Gone` are tri-state `ingest.Flag` values (`FlagUnknown`,
the zero value, keeps the stored value). Poster reports are the only source
of a current name (§1e).

**Conversation descriptors** (`ingest.Conversation`): native ID and kind
(`public_channel`, `private_channel`, `dm` or `group_dm`) are required; an
empty name keeps the last one. The list is the instance's **included set**: a
conversation no longer listed keeps its rows but its messages and membership
are refused until it is listed again
([ingester-core.md, Selection and deselection](ingester-core.md#selection-and-deselection)).

**Membership reports** (`ingest.MembershipReport`), one per included
conversation: current members, a `Complete` flag and, when incomplete,
`NonMembers`, the posters confirmed absent. Complete means anyone unlisted is
not a member; incomplete means listed are members, confirmed non-members are
not, and anyone else is unknown.

### 1.3 Report the present; recall keeps history

Every output describes what is true now; no contract type has a history or
change-time field. `recall` records when it observed each fact: names accrue
with first- and last-seen times and sequence numbers, and a leaver keeps its
row with the current flag false (§1e). Rename handling (A→B→A), same-second
ordering, leavers and flag defaults are written and tested once in core, so
every source behaves the same and connectors stay small and stateless, as
most sources expose only their present. The consequences are stated once, in
[ingester-posters-jsonl.md, Honest limits](ingester-posters-jsonl.md#honest-limits).

### 1.4 Error classes

A failure is an `*ingest.Error` carrying one class from the closed
`ingest.ErrorClass` set in
[`connector_errors.go`](../../internal/ingest/connector_errors.go). Any other
error, or a class outside the set, counts as `internal` (`ingest.ClassOf`).

| Class | Meaning |
| ----- | ------- |
| `auth` | The source refused the connector's credentials. |
| `rate_limited` | The source asked the connector to slow down; `RetryAfter` carries its retry instruction, if any. |
| `conversation_unavailable` | One conversation cannot be read, for example archived or access removed. |
| `source_unavailable` | The source as a whole cannot be read, for example a missing file or an unreachable service. |
| `malformed_source` | The source returned data the connector or core refuses; `Line` carries a 1-based line where the source has lines. |
| `internal` | Anything else, including failures inside `recall` and errors that are not an `*ingest.Error`. |

Core raises `malformed_source` itself for a message, poster report,
membership report or conversation list that lacks a required field, carries
an invalid ID or repeats a conversation ID, with fixed detail that never
echoes the value. Health records the class with a short detail
(`HealthDetail`: line, retry hint, the error's `Detail`), shown to operators,
so it never carries message-derived data; the text of a non-`*ingest.Error`
is never used. How far each failure reaches is in
[ingester-core.md, Errors and isolation](ingester-core.md#errors-and-isolation).

### 1.5 The push seam (test corpus loading)

The `testingester` source
([`internal/ingest/testingester`](../../internal/ingest/testingester/testingester.go))
implements `ingest.Ingester`: its `Run` emits `ingest.Event` values through
`Sink.Emit`, some built with the Slack mapping helper `slack.MapNewMessage`
([`internal/ingest/slack`](../../internal/ingest/slack/mapping.go)). The
sink, `core.IngestSink`, performs every store effect. An event has exactly
one of three payloads:

| Kind | Payload | Sink behavior |
| ---- | ------- | ------------- |
| `KindNewItem` | `NewItem` | Items row, FTS row and chunk and embed pending work in one transaction. |
| `KindEdit` | `Edit` | Enqueue an edit-propagate row; no in-place change, re-chunk or re-embed. |
| `KindDelete` | `Delete` | Enqueue a delete-propagate row; no in-place removal. |

Edits and deletes are **enqueue-only** at ingest, on this path and the
connector path alike: propagation's input contract is that queue.

### 1.6 Why no connector code imports the store

`internal/ingest` and every package beneath it (every connector and the
shared Slack mapping package), and the runner `internal/connector` and every
package beneath it, import nothing from `internal/store`. All persistence
lives behind core, so adding a source means implementing `ingest.Connector`
and configuring an instance, and query, filter, propagation and index code
never change. The runner also reads no file, environment variable or
`internal/config` (its settings are passed in), and no CLI or MCP binding may
import it (`audit.DefaultBindingForbidden`), so no request path can drive
cycles. The structural tests in
[`internal/ingest/ingester_test.go`](../../internal/ingest/ingester_test.go)
enforce these rules, using the forbidden list in
[`testkit/audit/importcheck.go`](../../testkit/audit/importcheck.go).

---

## 1a. ChunkWorker — pending_chunk → chunks table → query path

The chunk worker drains `pending_chunk` rows into chunk rows (FTS and
vector) that feed the chunk retrieval legs; it serializes whole derivations
and shares its failure policy with the summary worker. Detail:
[ingester-chunk-worker.md §1a](ingester-chunk-worker.md#1a-chunkworker--pending_chunk--chunks-table--query-path).

---

## 1b. Connector identifiers

Every identifier rule (instance names, poster IDs, conversation references,
external IDs) lives in the leaf package `internal/ident`, whose errors never
echo the value. Detail:
[ingester-persistence.md §1b](ingester-persistence.md#1b-connector-identifiers).

---

## 1c. Connector persistence

Connector state lives in migrations 007, 008, 011 to 014 and 022. Persistence
and lifetime rules:
[ingester-persistence.md §1c](ingester-persistence.md#1c-connector-persistence).

---

## 1d. The generic connector core

Scheduling, backfill, cursors, catch-up, idempotent re-delivery, edit
detection, presence-derived deletes and per-instance health live in core,
never in a connector. Detail:
[ingester-core.md §1d](ingester-core.md#1d-the-generic-connector-core).

---

## 1e. Posters, names and membership

Only poster reports set a current name; names accrue in a durable
observation order; posters are never merged by name; leavers keep their
membership rows. Detail:
[ingester-posters-jsonl.md §1e](ingester-posters-jsonl.md#1e-posters-names-and-membership).

---

## 1f. The JSONL connector

A real connector over one file in JSONL connector format v1, resuming from a
fingerprinted position and stopping at a malformed record's line. Detail:
[ingester-posters-jsonl.md §1f](ingester-posters-jsonl.md#1f-the-jsonl-connector).

---

## 1g. Thread keys and item metadata

A connector item's thread key is its root's native message ID, the same
whatever order root and replies arrive in; a late-root re-key is not an
edit. Detail:
[ingester-chunk-worker.md §1g](ingester-chunk-worker.md#1g-thread-keys-and-item-metadata).

---

## 1h. Connector configuration

`connectors.yaml` is read at start through one loader; instance names are
permanent once they hold data; config errors never echo a value. Detail:
[ingester-serve.md §1h](ingester-serve.md#1h-connector-configuration).

---

## 1i. Deployment modes, the latch and the refusal order

How configured instances, `visibility.yaml` and the enforcement latch
decide a state directory's deployment mode, and when message reads and
annotate are refused, is in
[read-path-visibility-modes.md](read-path-visibility-modes.md).

---

## 1j. Connectors in serve

Serve runs one isolated loop per enabled instance, status reads health and
conversation rows from durable state on every call, and serve closes the
store only after its writers stop or the shutdown grace ends. Detail:
[ingester-serve.md §1j](ingester-serve.md#1j-connectors-in-serve).

---

## 1k. The Slack connector

A `kind: slack` instance polls one workspace through ordered bot Readers,
each with its own counted, paced client. Their complete listings form the
included union; exhaustive listing is the explicit Purge opt-in, subject to
the [generic lifetime rules](ingester-persistence.md#lifetimes).
Authentication, Reader choice and failover, posters, membership, mentions
and the base-URL override:
[ingester-slack.md](ingester-slack.md#1k-the-slack-connector). Messages,
history, threads, the trailing rescan and the older band:
[ingester-slack-history.md](ingester-slack-history.md).

---

## 2. The upgrade window

During a model-upgrade window the ingest gate refuses message ingestion. What
opens and closes the window is in [model-upgrade.md](model-upgrade.md). The
chunk and embed workers claim nothing while it is open; their rows drain
after the flip under the new model, or after a cancel under the unchanged
one, with no restart
([model-upgrade.md, Ordinary vector writes during the window](model-upgrade.md#ordinary-vector-writes-during-the-window)).

Connector instances:

- **Messages are gated.** Every connector message passes `core.IngestSink`
  and its gate, `core.IngestChecker`. The runner asks the gate
  (`ConnectorCore.MessageGate`) after the membership and poster step; while
  it refuses, polling and backfill fetch nothing, store nothing and move no
  cursor. If the window opens mid-page, core refuses the next message before
  any store access, the page's cursor is not stored, and the cycle emits no
  more. Presence reports are gated the same way, so no delete is derived in
  the window.
- **Catch-up comes from the cursors.** After the window the next cycles
  resume from stored cursors; a cut-short page is fetched again harmlessly.
- **A refusal is not a failure.** It is not an error class and does not
  change health.
- **Membership and poster refresh continue**, ungated, so a long upgrade
  never by itself makes membership or names stale.
- **Ingestion needs no sidecar.** With the chunker or embedder down, messages
  are still stored and their pending work waits for the sidecar.

---

## 3. Design-decision index

The decisions behind the connector design, each with a short
rationale and the section that states it, are in
[ingester-decisions.md](ingester-decisions.md).
