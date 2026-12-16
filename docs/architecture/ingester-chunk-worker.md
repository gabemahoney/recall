# Ingester: the chunk worker and thread keys

Part of the ingester architecture ([ingester.md](ingester.md)): how pending chunk work
becomes chunk rows (§1a), and how connector items get their thread keys and
metadata (§1g), which decide how they chunk.

---

## 1a. ChunkWorker — pending_chunk → chunks table → query path

A new item enqueues chunk and embed work in its insert transaction
([ingester.md §1.5](ingester.md#15-the-push-seam-test-corpus-loading)). The
**ChunkWorker** (`internal/worker/chunk.go`) drains the chunk half as a
background goroutine in `recall serve`.

### What it does

For each `pending_chunk` row:

1. Resolve the trigger item from its `(source, external_id)` payload and
   check the [purge gate](#cutover-purge-deferral).
2. Re-derive the whole source+scope batch, chronologically, so boundary
   decisions see both neighbours.
3. Partition the batch's uncovered suffix with tier-1 heuristics
   (`decideBoundary`) into confident spans and unresolved boundaries. Three
   signals make a confident boundary: a time gap, a participant change after
   a monologue, and a **thread wall**, when two adjacent items disagree on
   their thread (one in a thread and the other not, or different threads). A
   connector item's thread is its thread key (§1g), a legacy item's its Slack
   `thread_ts`; a connector/legacy pair always walls (it cannot share a
   (source, scope), so this only keeps the outcome deterministic).
4. Write confident spans of two or more items as **chunk rows**
   (`store.WriteChunk`): `chunk_text`, `ts_start`, `ts_end`, constituent
   item IDs and a chunk embedding from the same embedder sidecar. Tier-1
   splits at each unresolved boundary; only a one-item side stays a
   singleton. Before writing, unresolved boundaries go in order to the
   optional tier-2 LLM `Resolver` (Tier-2 requests below): no-split merges
   the spans, split keeps them apart; without a Resolver the split stands.
5. Mark the row complete or send it back to retry. Only a row whose payload
   does not decode is marked `failed`.

The worker has the embed worker's `Start` / `Stop` / `Drain` lifecycle,
in-memory exponential backoff per row and `RequeueInProgress` backstop on
restart. Every chunk-text embed, halved pieces and the health breaker's probe
included, passes serve's embedder gate
([ingester-serve.md, What serve runs](ingester-serve.md#what-serve-runs)).

### LLM decoding

The tier-2 boundary resolver and the chunk topic-summary generator both send
explicit `"temperature":0` to llama-server for greedy decoding. This avoids
sampling variation in boundary verdicts and summaries when the same prompt
is retried or re-drained; it does not guarantee identical output across
model or runtime changes. Response token caps still apply, and a truncated
response remains a rejection under the retry policy below.

The internal `llm.CompletionRequest.Temperature` field is `*float32`: `nil`
omits `temperature` from the wire request and uses the server default; a
non-nil pointer sends its value as written, including zero. The boundary
and summary callers each pass a pointer to zero.

### Idempotency and serialization

Re-draining is idempotent: step 3 skips items already covered
(`ChunkCoveredItemIDs`), and a written chunk is never reopened for a later
item. Only dissolving a chunk (an edit, a delete, or a thread regroup, §1g)
makes its items uncovered again.

The covered read and the `WriteChunk` commit are separate transactions, so
the worker serializes each whole derivation (covered read → partition →
Resolver → embed → write) behind one per-worker lock, shared by the `Start`
pool and any concurrent `Drain` / `DrainN` / `ProcessOne`. A pool above one
therefore does not parallelize derivation (the default is one). Edit and
delete propagation and thread regroups do not take the lock; `WriteChunk`'s
write-time checks keep them from leaving a stale chunk (below). The lock is
held for a whole attempt, Resolver requests included, so a long backlog holds
up every other conversation: on a `cpu` chunker ~150 unresolved boundaries
take ~38 requests, about 15 minutes. Two processes chunking one database is
not supported.

### Failures and retries

The **message embed worker** (`internal/worker/embed.go`) marks a row `failed`
for a malformed payload or a typed refusal of the message's own text (HTTP
400, 413 or 422) confirmed by an immediate successful embedder probe. The
attempt must remain uncancelled. A `failed` row is final; the probe prevents
an embedder that refuses every input from failing jobs. Every other failure,
including a failed probe or malformed embedder answer, retries without limit
behind other pending work. The worker writes no log lines. A refused message stays
findable by lexical search and through any existing chunks; its stored
vectors are unchanged. An edit enqueues a fresh job. This policy applies
with or without Catch-Up.

The **chunk and summary workers** share the policy in
`internal/worker/retry.go`. The summary worker drains `pending_summary` rows
into chunk topic summaries. Every failed chunk or summary attempt is one of:

- **A rejection**: the backend was reached and refused or garbled one
  request (LLM or embedder HTTP 400, 413 or 422; an embedder answer that does
  not decode or has the wrong vector count; a malformed or truncated LLM
  response; Resolver verdicts that do not match the boundaries). A row builds
  the same requests every attempt, so its own rejection repeats.
- **A malformed payload**: marked `failed` at once.
- **Anything else**: unreachable, timeout, 5xx, any other 4xx (wrong URL or
  key, busy, TEI's 424), cancellation, store or untyped errors. These fail
  every row alike, so they retry without limit and never halve, split or
  count against a row.

**The health breaker.** A backend that refuses everything (context too small
for any prompt, wrong model, garbage endpoint) must not fail or permanently
split the whole queue. So a rejection is the row's own only when the backend
answered another request of the same attempt, or answers the probe, a
re-send of the latest request it answered. Each worker keeps one breaker per
backend (the ChunkWorker one each for chunker and embedder, the summary
worker one for the chunker):

- **healthy**: the latest evidence is an answer. An attempt works around its
  rejections in full, sending the probe before keeping a result that rests on
  them if none of its requests was answered. A refused probe turns it
  refusing, and the attempt keeps nothing for that backend.
- **refusing**: the latest probe was refused, or nothing has been answered
  since start (a new worker starts here, with a trial due at once). An
  attempt stops at its first rejection and retries, writing and counting
  nothing for that backend. One trial attempt per minute works around in
  full, so a backend that answers only small requests still proves healthy.
  Any answer turns it healthy.

A summary probe whose chunk has been dissolved, deleted or made a singleton
sends nothing and counts as no probe (refusing, retried). A probe that fails
any other way changes no state.

| Failure | Tier-2 Resolver (chunk) | Embedder (chunk) | Summary |
|---------|-------------------------|------------------|---------|
| Rejection, the row's own | Request bisected; a single boundary still rejected stands as a split; the row completes | Span halved; a rejected span or piece of 2 or 3 items is given up; the row completes | Counts toward the row's cap of 3; the third marks it `failed` |
| Rejection, not confirmed | Retried without limit; nothing written | Retried without limit; spans already written stay | Retried without limit; not counted |
| Anything else | Retried without limit | Retried without limit | Retried without limit |

**Tier-2 requests.** Boundaries go to the Resolver in order and verdicts are
recombined in order. A request takes the next boundaries while they fit both
caps, at most four (`boundaryBatchMax`) and at most 1,800 bytes of rendered
items with timestamp and author (`boundaryBatchBytes`), and always at least
one. The caps keep each request inside the LLM client's 90 s timeout on the
slowest documented chunker (`cpu` mode, ~34 prompt tokens/s) whatever the
text: digit-heavy text approaches one token a byte, so four such boundaries
would take ~105 s, while the byte cap bounds a request at ~61 s plus ~8 s of
output, leaving room to wait behind a summary request for the chunker's one
slot. A timeout is an outage, not a rejection, so a too-slow request would
fail every attempt. The response budget is 32 + 32·n tokens, so a runaway
decode ends quickly as a truncated (rejected) response. Verdicts already
given survive a failed attempt in memory and are reused for the same
boundaries (same items, texts and effective thread signals,
`itemThreadSignal`), so a timeout costs one request. A completed row drops
its conversation's carried verdicts; the memory holds at most 1024
(`maxRememberedRuns`, emptied when a failed attempt would overflow it) and is
lost on restart.

**Tier-2 bisection.** A rejected request is halved and each half resolved
recursively; a single boundary still rejected stands as a split, so search
stays correct. A rejected request of n boundaries costs at most 2n−1
requests, and an attempt sends the chunker at most one probe.

**Embedder halving.** A span whose chunk text the embedder rejects is halved
into pieces of at least two items, recursively. A rejected span or piece of
two or three items is given up: its items get no chunk and stay searchable
through item-side retrieval. The row's other spans are written either way.

**Remembered splits and pieces.** When a row completes, its given-up pieces
are remembered, and so is every split boundary with one item alone on each
side (those items stay uncovered, so every later row would derive the
boundary again). Later rows re-send neither: a remembered boundary stands as
a split without a request, and a given-up piece's items are left out of later
spans. Other splits and merges need no memory, since a written chunk covers a
side. Each entry is keyed by its items' IDs, texts and effective thread
signals (`runKey`; connector/legacy identity plus the applicable thread key,
so unrelated metadata does not affect it). The next queued row of the
conversation forgets a given-up piece if any item changed text or thread
signal (a metadata-only [late-root re-key](#thread-keys) included) or was
deleted, and retries its remaining items. The memory is in-process, lost on
restart, and holds at most 65,536 boundaries and 65,536 pieces
(`maxRunSetMembers`, oldest forgotten first), far beyond any real
conversation; a forgotten entry is sent once more and remembered again.

**Summary rejection cap.** `DefaultMaxRejectedAttempts` (3). Once a row's
rejection is confirmed, later ones count without another probe while the
breaker stays healthy. The count is in memory, so a restart allows a fresh 3.

**Failed rows.** A `failed` row is never claimed again, even after a restart.
A failed summary row leaves its chunk without a topic summary; the chunk is
still searchable. Failed chunk and summary rows appear only in the log and
in `pending_work`.

**Retried rows step aside.** For embed, chunk and summary work,
`ClaimPending` takes the oldest `enqueued_at` first, and every failure retry
goes through `store.RetryPendingLast`, which moves the row one second past
the newest pending row of its kind, so a few failing rows
cannot starve the rest. `enqueued_at` is only a claim-order key and can run
ahead of wall time in a long outage. A claim skips at most 256 rows still in
backoff (one SQL variable per ID). An omitted row may retry early, after the
pending rows ahead of it have been tried.

### Cutover Purge deferral

The chunk and message embed workers claim ordinary FIFO work, then check
whether the resolved item's conversation belongs to a `running` Cutover
Purge's unfinished set. They check before derivation or item embedding,
and again before each chunk-span embed. Pending or refused purges, completed
purges and conversations outside the unfinished set do not defer work.

A purging job returns behind already-pending work through
`store.RetryPendingLast`, without a failure count, failure log or backoff
increase. `ProcessOne` returns `worked=false`; `Drain` and `DrainN` return
immediately, even if eligible work remains behind it. Each background pool
goroutine waits one `PollInterval` (default 250 ms) before claiming again,
outside all write transactions. Eligible jobs keep their relative FIFO
order, but each purging row encountered can add one poll interval of delay:
with one worker, 1,000 such rows can add about 250 seconds. Claims do not
scan the purging prefix under the write lock.

Early checks avoid backend work; correctness rests on `store.WriteChunk`
and `store.WriteEmbedding` checking again inside the same write transaction
as the chunk or vector write. A refused write returns
`ErrConversationPurging` without changing derived rows or enqueuing summary
work, including when the purge was fixed during an embed call. Vector
membership uses the stored entry's conversation, not the caller's partition
fields. This prevents chunk replenishment so the
[purge can finish without embedding success](ingester-core.md#cutover-purge).
Jobs remain durable pending work across restarts and complete through the
existing missing-item path after deletion, without waiting for new backoff.

### Other held writes and concurrent changes

**A model upgrade is not a failure.** While one is in progress the worker
claims nothing. A write refused because an upgrade entered or a flip
committed mid-attempt goes back through `store.RetryPending` in place, with
no backoff or log line, keeping the chunker's verdicts
([model-upgrade.md](model-upgrade.md#ordinary-vector-writes-during-the-window)).

**An edit, delete or thread regroup during an attempt is not a failure.**
`store.WriteChunk` writes only while:

- every constituent exists and holds the text the chunk was built from
  (`ChunkWrite.ConstituentTexts`);
- every constituent holds the `metadata_json` its walls were decided on
  (`ChunkWrite.ConstituentMetadata`, `""` compared as `{}`), catching a late
  root re-keyed since the read and metadata-only edits;
- the (source, scope)'s thread grouping generation is still the one read
  before the items (`ChunkWrite.ThreadGroupingGeneration`), catching a root
  stored after its replies, which changes no stored item (§1g).

Inside its transaction the upgrade and active-model checks come first and
still win, then source and scope (a mismatch is an error,
`ErrChunkSourceMismatch` or `ErrChunkScopeMismatch`), then text and metadata,
then the purge gate, then the generation. When text, metadata or generation
has changed, or a constituent is gone, it writes nothing (no chunk, FTS row,
vector or summary job) and
reports a skip. The worker stops the attempt (`errSpanChanged`) and sends the
row back as for a held write; chunks already written stay, and the next
attempt derives the conversation again. Completing the row instead could
leave the span's other items unchunked for good, since a delete re-chunks
only the chunks it dissolves. A regroup runs once per thread, so the row does
not spin. The embed worker's `store.WriteEmbedding` makes the same text
check (`Embedding.Text`) and completes the row on a skip: a deleted item
needs no vector, and an edit enqueued its own re-embed.

**Logging.** Both workers write to serve's stderr, prefixed
`recall chunk worker: ` or `recall summary worker: `: each row marked
`failed`, each completed chunk row that worked around a rejection, and
retries, rate-limited to one per minute per worker. Formats and operator
actions are in
[sidecars.md, Chunk and summary worker log lines](../operator/sidecars.md#chunk-and-summary-worker-log-lines).

### Relationship to the query path

Chunk rows feed two retrieval legs in `internal/core/query_chunk.go`: chunk
FTS (`appendChunkLexicalHits`), which finds chunks whose combined text
matches when no single item does, and chunk KNN (`appendChunkSemanticHits`),
which reuses the item leg's single query embedding. They run after item-side
retrieval and chunkification and before the final re-sort;
`dedupChunkVsConstituent` keeps a chunk and its constituents out of the same
results, and scores merge as in the
[query-results.md, Score field convention](../reference/query-results.md#score-field-convention).
Without the ChunkWorker the chunks table stays empty, and serve silently
degrades to item-only retrieval.

---

## 1g. Thread keys and item metadata

Connector items only; legacy Slack items keep their own metadata, including
`thread_ts`. The rules live in the file comments of
[`connector_messages.go`](../../internal/core/connector_messages.go) (where a
key is decided) and [`thread_keys.go`](../../internal/store/thread_keys.go)
(what a re-key or regroup writes).

### Item metadata

The message path ([ingester-core.md §1d](ingester-core.md#the-message-path)) writes a new
connector item's metadata once, with fixed source-neutral keys: conversation
name and kind, thread key, mentioned poster IDs and author name at ingest.
The keys, values and `--filter` matching are listed once, in
[query.md, Connector metadata keys](../reference/query.md#connector-metadata-keys); the
names are in
[`internal/coretype/connector_metadata.go`](../../internal/coretype/connector_metadata.go)
and never collide with legacy Slack keys.

- Absent optional values are omitted, never written empty.
- The conversation kind is always written; its presence marks a connector
  item, for the chunker's thread signal and the late-root re-key.
- Edits and re-deliveries never rewrite metadata; the only later change is a
  late root's thread key.

### Thread keys

A thread key is the root's native message ID, unique within the
conversation, which is the item's (source, scope), the only range the chunker
compares keys in. At ingest:

- **A reply** (its `ThreadRootID` names another message) gets its root's ID.
- **A root** gets its own ID: when it reports its own ID as `ThreadRootID`,
  or when a stored item in the same (source, scope) already carries its ID as
  thread key, whatever the timestamps.
- **Anything else** gets no key.

**Keys do not depend on arrival order.** Whichever of the root and its first
stored reply arrives second does the regrouping, inside its own insert
transaction:

- **Root stored after its replies.** The root is keyed with its own ID; every
  chunk holding one of those replies is dissolved and the root's own pending
  chunk work re-chunks them. The replies are otherwise untouched.
- **Root stored before its replies (a late root).** When a reply names a
  stored connector root with no key yet, the root's key is recorded in its
  metadata, every chunk containing it is dissolved (FTS row, chunk vectors
  and chunk row, as an edit dissolves one), and one re-chunk is queued.

**A regroup does not force one chunk.** The re-chunk compares neighbours as
usual, so root and reply share a chunk only when no uncovered item outside
their thread sits between them and no time gap separates them.

**A late-root re-key is not an edit.** Text, FTS row, annotations, item
embedding and connector data are unchanged and no edit-propagate or embed
work is queued; only the grouping is recomputed.

**It runs once per thread.** Both regroupings ride an admitted message's
insert, so a re-delivered reply re-keys nothing and a keyed root is never
re-keyed.

**A chunk in flight is skipped, not written.** The worker reads items well
before it writes their chunks, so a regroup can land in between.
`WriteChunk` skips such a chunk (§1a). A re-key rewrites the root's
`metadata_json`, so only a chunk holding the root can be wrong, and it fails
the metadata check. A root stored after its replies changes no stored item,
so `regroupThreadTx` raises the (source, scope)'s thread grouping generation
when it finds replies; the worker reads it (`Store.ThreadGroupingGeneration`)
before the items. A re-key does not raise it, or a new thread's first reply
would skip every in-flight chunk of the conversation. The generation is a
`service_metadata` row keyed `thread_grouping_generation:"<source>" "<scope>"`,
written only by the regroup (no row means 0), beside the active model row
([model-upgrade.md](model-upgrade.md#1-durable-state)). The full argument is
"A chunk in flight" in [`thread_keys.go`](../../internal/store/thread_keys.go).

**A written chunk is not reopened by a later reply**: the reply is keyed with
the root's ID but chunked outside it.

**Finding a root's replies is one index search.** For every new non-reply
message core asks whether a stored item already carries its ID as thread key.
Migration 011 indexes connector items by (source, scope, thread key)
([ingester-persistence.md §1c](ingester-persistence.md#the-thread-key-index-011)); without it, a
newest-first backfill, where almost every message is such a lookup, would be
quadratic in the conversation's size.
