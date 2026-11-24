# Model upgrade: startup routing and the upgrade engine

Scope: serve's startup routing on the embedding model, the upgrade engine
that moves the corpus to the configured model, how ordinary vector writes
wait out the window, and the crash safety and invariants of each step.
Operator steps, log lines and rollback are in the runbook,
[upgrade-and-availability.md](../operator/upgrade-and-availability.md), what
the surfaces report in [availability.md](../operator/availability.md), and
connector ingest in [ingester.md §2](ingester.md#2-the-upgrade-window).

The rules below concern messages. Topic model reads and search are in
[topics-storage.md §10](topics-storage.md#10-storage-and-isolation) and
[topics-search.md §25](topics-search.md#25-internal-semantic-and-hybrid-search);
the flip's conditional Topic state write is in §5.

| File | Owns |
|------|------|
| `internal/startup/modelcheck.go` | `DecideStartup`: the routing decision |
| `cmd/recall/serve.go` | Acting on each route; the engine goroutine; exit posture |
| `internal/upgrade/engine.go` | `Run`: the engine's stages, third-model handling |
| `internal/upgrade/enter.go` | `EnterUpgradeMode`: durable entry and resume |
| `internal/upgrade/enumerator.go` | The resumable corpus cursor: `ResumeAfter`, `ResumeKey`, `SeekTo` |
| `internal/upgrade/reembed.go` | `ReEmbed`: the batched re-embed loop, `HaltError` |
| `internal/upgrade/coverage.go` | `CoverMissing`: the pre-flip coverage check |
| `internal/upgrade/flip.go` | `Flip`, `ErrNothingToFlip`, deferred deletion, `OrphanCleanup`, `CancelPendingUpgrade` |
| `internal/availability/upgrade_schema.go` | The `upgrade_state` schema, its migration, the row type, the resume key type |
| `internal/availability/upgrade_writer.go`, `upgrade_reader.go` | The row's only writer and readers: `UpgradeStateReader`, and `UpgradeInProgressTx` for a read inside a write transaction |
| `internal/store/upgrade.go` | Upgrade-side vector writes, `EmbeddingIDsByModel`, deletion by model |
| `internal/store/embeddings.go`, `chunks.go` | The ordinary vector writes (`WriteEmbedding`, `WriteChunk`), their upgrade gate (`ErrUpgradeInProgress`) and their write-time text, metadata and thread-grouping checks, all after the gate |
| `internal/worker/embed.go`, `chunk.go` | The embed and chunk workers: `writeModel` (hold, or the active model, before each claim) and `heldWrite` |

---

## 1. Durable state

The message engine uses three pieces of database state; the flip also writes
the Topic bookkeeping singleton (§5).

- **The active model**: the `active_embedding_model_id` row of
  `service_metadata`. Every message query's KNN filter scores only vectors
  under it (`store.KNNSearch` is the single construction site), and the
  ordinary vector writes refuse any other model. Only first-run
  initialization in `DecideStartup` and the flip set it.
- **The upgrade-state row**: the `upgrade_state` table holds at most one row
  (`id = 1`); `in_progress = 1` means an upgrade is in progress. It is the
  upgrade gate: status, the query gate, the ingest gate, the ordinary vector
  writes and the embed and chunk workers all read it, in serve and in
  one-shot CLI commands, so the gate holds across processes and restarts.
- **Vectors**: rows of the `embeddings` vec0 table, keyed `kind:id:model_id`,
  so two models' vectors coexist and the new index is built beside the live one.

### The `upgrade_state` row

| Column | Meaning |
|--------|---------|
| `id` | Always 1 (`CHECK (id = 1)`) |
| `in_progress` | 1 while an upgrade is in progress |
| `done` | Entries of the pass the loop has finished and saved: each re-embedded, or skipped by its batch's write as edited or deleted (§4). A count, not a position. A keyed resume recounts it at entry (§4), so it can come out lower than saved. Only a row with no key treats it as a position |
| `total` | Items plus chunks within the entry snapshot taken once the gate is up (§4) |
| `target_model` | The model the upgrade is heading to, recorded at entry; NULL on a row written before the column existed |
| `resume_item_id` | The resume key's item half: the last item the pass re-embedded or skipped, 0 if none. NULL on a row with no key |
| `resume_chunk_id` | The resume key's chunk half, 0 until the pass reaches the chunks. NULL on a row with no key |

The resume key is a pair of high-water marks: the pass is done with every
item at or below `resume_item_id` and every chunk at or below
`resume_chunk_id`. Item and chunk IDs are `AUTOINCREMENT` and never reused,
so no entry can later appear at or below the key. Two kinds of entry can sit
below it with no `target_model` vector, an item edited after or while it was
re-embedded and an entry a positional seek skipped; the coverage check (§4)
re-embeds both. The reader reports a key only when both columns are
non-NULL.

Writers, all in `availability.UpgradeStateSQLWriter`:

- `SetInProgressFor(target, done, total)`: the whole row, no key, in one
  statement (a fresh entry, or a resume of a row with no key).
- `SetInProgressAt(target, done, total, key)`: the whole row with the key, in
  one statement (after each committed batch, and at a keyed resume's entry).
- `SetInProgress(done, total)`: keeps the target, clears the key (stage 0's
  reset only).
- `Clear()` deletes the row (cancel); `Flip` deletes it in its own
  transaction (§5).

The table is not a numbered store migration. Every write runs
`EnsureUpgradeStateSchema` inside its own `IMMEDIATE` transaction, creating
the table and adding any missing column under the write lock. The reader
never migrates: a missing table or row reads as no upgrade, and missing later
columns read as an empty target and no key, so read-only `recall status`
works against any database. The DDL and identifiers live only in
`upgrade_schema.go`.

---

## 2. Startup routing

The routing and worker rules below apply with semantic search on or its key
absent. Off bypasses routing; its upgrade check before writes and worker
selection are in [Semantic search switch](semantic-search.md#semantic-search-switch).

`DecideStartup` runs after `model_config.yaml` is accepted and the model
probe confirmed it or was indeterminate (a refusal exits before the database
is touched: [upgrade-and-availability.md, Configuration refusal cases](../operator/upgrade-and-availability.md#configuration-refusal-cases)),
after the store opens and the deployment resolves, and before the scheduler
and MCP host start. Its inputs are the configured model, the active model and
the `upgrade_state` row.

An unreachable backend, or no resolved embedder, gives an indeterminate
probe (`config.ErrProbeUnreachable`); a valid explicit config is still
mandatory, and normal, first-run and cancel starts take the degraded path.
The resolver error keeps its priority over a config error. A reachable
backend's model or dimension mismatch refuses startup. Upgrade and resume
stop before the host starts when no embedder resolves.

The message workers (embed, chunk, summary, edit- and delete-propagate) start
in `serve.OpenRuntime`, before routing, and run on every route. Topic
background work starts after routing; on upgrade and resume it records the
incoming model before `upgrade.Run` launches, and the engine never waits for
it ([topics-storage.md, The current Topic model](topics-storage.md#the-current-topic-model)).

[Semantic Catch-Up entry](semantic-search.md#semantic-catch-up) follows
successful routing and current Topic model settlement, before the MCP host
starts, on first-run, normal, cancel, upgrade and resume routes. This also
applies to permitted starts without a resolved embedder.

| `upgrade_state` row | Recorded active model | Route (`startup.Kind…`) | Reason |
|---------------------|-----------------------|-------------------------|--------|
| In progress | Set and equal to the configured model | `KindCancelUpgrade` | The operator reverted the config mid-upgrade. Cancel abandons the recorded target and keeps serving on the active model |
| In progress | Anything else (differs, or unset) | `KindResumeUpgrade` | An interrupted upgrade owns routing. The engine decides whether saved progress is reusable (§4) |
| Absent | Unset | `KindFirstRunInit` | Nothing was ever embedded. `DecideStartup` records the configured model as active; no upgrade state is written |
| Absent | Equal to the configured model | `KindNormalStartup` | Config and database agree |
| Absent | Differs from the configured model | `KindUpgrade` | The operator changed the model |

Rules of the decision:

- **The row is checked first.** An in-progress row decides between cancel
  and resume whatever else holds.
- **Resume versus restart is the engine's call**, so the gate stays up
  through a restart toward a third model: the row is never cleared and
  re-created.
- **`DecideStartup` only decides.** Its one write is first-run
  initialization's active model.
- **Errors surface.** A failure to read the row or active model, or to
  record the first-run model, exits serve non-zero. Unlike the availability
  probes, routing never reads an unreadable row as no upgrade.
- A row in progress with no active model routes to resume, and the engine's
  precondition (§4) refuses it; normal operation never produces it.

---

## 3. How serve acts on each route

| Route | Serve's action | Fatal (exit non-zero) | Logged, serve continues |
|-------|----------------|-----------------------|-------------------------|
| Normal | `upgrade.OrphanCleanup` (§6) | — | Orphan cleanup failure |
| First-run init | Nothing further | — | — |
| Cancel | `upgrade.CancelPendingUpgrade` (§5), then a `cancelledUpgradeSummary` log line | A cancel error not wrapping `ErrAbandonedVectorsNotDeleted`: the row is still set, and the next start cancels again | An error wrapping `ErrAbandonedVectorsNotDeleted`: the cancel took effect; the next start's orphan cleanup deletes the leftovers |
| Upgrade, resume | Launch `upgrade.Run` in a goroutine, beside the host | No embedder resolved | — |
| Unrecognized kind | — | Always | — |

A `DecideStartup` error is fatal before any route; every fatal exit above
happens before the host starts. The cancel summary's lines are in the
runbook's rollback section ([upgrade-and-availability.md, During the upgrade: return to the old model](../operator/upgrade-and-availability.md#during-the-upgrade-return-to-the-old-model)).

### The upgrade path

Upgrade and resume set `isUpgradePath`; cancel does not, since the row is
cleared by the time serve continues. On the upgrade path the host starts in
its own goroutine and answers status, while queries and ingest are refused by
the availability gate. The engine goroutine is tracked by the teardown, so
the store never closes under it
([ingester-serve.md, Serve posture](ingester-serve.md#serve-posture-the-store-closes-after-its-writers-stop)).

| `Run` returns | Serve |
|---------------|-------|
| `nil` (flipped, or nothing to flip) | Logs `recall serve: upgrade complete`, keeps serving |
| `*HaltError` (embed backend failure) | Logs `upgrade halted`, shuts down, exits non-zero |
| Any other error | Logs `upgrade failed ...; shutting down`, shuts down, exits non-zero |

`Run` errors only before the flip commits, so with the config unchanged the
next start routes back into the upgrade; once the flip commits it returns
`nil` whatever the superseded deletion does (§6). The engine's error takes
precedence over a host error. Exiting is deliberate: a process that cannot
finish never sits refusing every query with no sign of failure.

---

## 4. The upgrade engine

`upgrade.Run(deps, Params{OldModelID, NewModelID})` is the single entry
point; serve passes the recorded active model and the configured model.

| Stage | What it does | Durable writes |
|-------|--------------|----------------|
| Precondition | Refuses unless an active model is recorded and equals `OldModelID`; otherwise stages 0 and 1b would delete the live index as foreign | None |
| 0. Progress ownership | Reads the row and lists foreign model IDs (vectors under neither model). When `abandonedTargets` names one and `done > 0`, resets progress | `SetInProgress(0, total)` |
| 1. Entry | `EnterUpgradeMode`: snapshot, count, decide fresh or resume, write the row (the gate), then snapshot, count and take `done` again | `SetInProgressAt` on a keyed resume, else `SetInProgressFor`; again, the same way, only if the second snapshot changed `done` or `total` |
| 1b. Foreign deletion | Deletes every foreign model's vectors | Vector deletes |
| 2. Re-embed | `ReEmbed` over the entries after the resume position | Vector batches, then `SetInProgressAt` per batch |
| 2b. Coverage check | `CoverMissing`: re-embeds every entry of the pass with no `NewModelID` vector | Vector batches only |
| 3. Pause seam | Blocks while `RECALL_UPGRADE_PAUSE_BEFORE_FLIP` names a file that does not exist yet (acceptance tests only; unset in production) | None |
| 4. Flip | `Flip(OldModelID, NewModelID)`: one transaction (§5) | Active model, upgrade row, conditional Topic phase start |
| 5. Superseded deletion | `DeleteSupersededVectors(OldModelID)` | Vector deletes |

### Entry and resume

`EnterUpgradeMode` captures `MAX(id)` of `items` and `chunks` as snapshot
caps and counts rows at or below them (`total`), at every entry, so `total`
reflects the corpus as it is now. It resumes only when the row is in progress
with `done > 0` and its target is `NewModelID` or unrecorded; otherwise it
starts fresh with `done = 0` and no key.

- **A keyed resume** recounts `done` as the surviving entries within the new
  caps at or below the key, so `total - done` is exactly the work left. The
  recount runs after `total`'s, so a racing delete can only lower `done`.
- **A resume without a key** keeps the saved `done`, capped at `total`.

The entry writes the whole row with `NewModelID` as target, raising the gate,
then snapshots and counts again. The pass uses the second snapshot's caps and
`total`, with `done` retaken by the same rule (`entryDone`), and the row is
rewritten, by the same writer, only if either changed. The second snapshot
closes a race: a row given an old-model vector between the first snapshot
and the gate would lose it to the superseded deletion with no replacement.
With the gate up no ordinary vector write commits, so the second snapshot
holds every row that can carry an old-model vector.

Rows created after the second snapshot are outside the pass and carry no
vector until the flip. A resume takes new caps, so items created since join
the pass at the end of the item segment. A snapshot item whose embed is still
pending is embedded twice, at the same row key: extra work, not a wrong vector.

### Re-embed with saved progress

The enumerator walks items, then chunks, ascending by ID within the caps,
with keyset pages and no read transaction across pages. It is positioned
once:

- **Keyed resume: `ResumeAfter(key)`**, at the first item above
  `resume_item_id`, else the first chunk above `resume_chunk_id`. IDs are
  never reused, so nothing between runs moves it.
- **Fresh entry**: the start of the stream.
- **Resume with no key: `SeekTo(done)`**, an `OFFSET` over the stream as it
  stands. It lands correctly only if nothing below was deleted or created
  since; the coverage check repairs what it skips. The first batch saves a
  key.

`ResumeKey()` returns the IDs of the last item and chunk emitted; it never
runs ahead to the end of a loaded page. Chunks are re-embedded from their
stored `chunk_text`; the chunker is never called. Each batch (at most 32
texts, `MaxBatchSize`):

1. Embed the batch. An embed failure or a mismatched vector count returns a
   `*HaltError` carrying the saved `done`; nothing was written.
2. `store.WriteUpgradeEmbeddings(NewModelID, batch)`, one transaction. It
   refuses a write under the active model (`ErrUpgradeModelIsActive`) or
   with none recorded. Per entry, it writes the vector (delete then insert by
   full row key) only if the row still exists and holds exactly the embedded
   text (`items.text` or `chunk_text`, compared in Go, not SQL); any other
   entry is skipped and counted. A failure rolls the batch back and is a
   plain error, not a halt.
3. Only then `SetInProgressAt` with `done + len(batch)` (skips included),
   `total` and `ResumeKey()`.

A crash between steps 2 and 3 redoes one batch idempotently. The loop is
sequential, so `done` and the key are monotonic. Stage 2 is skipped when
`done >= total` (the coverage check still runs); when
`OldModelID == NewModelID`, stage 2 and the coverage check are both skipped.

**Why the write checks the text.** A page (up to 256 entries) is read before
its batches are written, so an edit or delete can land in between; writing
anyway would leave a `NewModelID` vector of old text (taken as covered) or an
orphan that survives the flip. `IMMEDIATE` transactions serialize the check
against the propagations. A skipped entry needs nothing more: a deleted one
needs no vector, and an edited item lost its vectors under every model and
is re-embedded by the coverage check. Chunk text is never updated in place,
so every chunk skip is a deletion. The skip count is logged once, when
non-zero ([upgrade-and-availability.md, During the upgrade window](../operator/upgrade-and-availability.md#during-the-upgrade-window)).

**The embedder gate.** Stage 2's and the coverage check's embed calls pass
serve's embedder gate (`EngineDeps.EmbedGate`; nil means ungated). Each batch
is one embedding stretch, open from enumeration until after step 3 (or a
halt, error or cancellation), and its embed call is one admitted message
batch that completes when the call returns. A gate wait ended by
cancellation returns the context's error, never a `*HaltError`. Entry, the
flip, deletions and orphan cleanup never touch the gate
([ingester-serve.md, What serve runs](ingester-serve.md#what-serve-runs),
[topics-embedder-gate.md](topics-embedder-gate.md#the-embedder-gate)).

### The coverage check

The flip, then the superseded deletion, would leave any entry of the pass
with no `NewModelID` vector with no vector at all. `CoverMissing` runs after
stage 2 (even when it had nothing to do) and before the pause seam:

1. Lists the IDs of every item and chunk vector under `NewModelID`
   (`store.EmbeddingIDsByModel`), in one pass over vec0's `embeddings_rowids`
   shadow table, the table `KNNSearch`'s candidate filter reads. The model
   decoded from each key decides, so a model whose ID merely ends in the
   same suffix is not counted.
2. Walks the pass's IDs (items, then chunks, within this run's caps) in
   keyset pages, loading text only for entries with no `NewModelID` vector.
3. Re-embeds those through steps 1 and 2 above, under the same embedder gate
   rules, so stale entries are skipped the same way.

It writes vectors only, never progress. An embed failure returns a
`*HaltError`, another failure a plain error; committed batches stay. Its
count and skip count are logged when non-zero (runbook, as above).

Because stale writes are skipped and an edit deletes the item's vectors, a
listed vector always means covered. The check repairs items edited during
the window (their IDs stay below the key) and entries a positional seek
skipped.

Known gaps, both closed after the flip by the embed and chunk workers:

- **An item edited between the check's listing and the flip** has no vector
  at the flip (never one of old text); its queued re-embed and re-chunk run
  after the flip, and queries are refused until then anyway.
- **Entries created after this run's caps** have no old-model vector to lose.

### A third model mid-upgrade

When the config names a third model, the saved `done` and key cover entries
embedded under another model; resuming would skip them all.
`abandonedTargets` decides whose progress the row holds:

| Row | `abandonedTargets` | Effect |
|-----|--------------------|--------|
| Not in progress | none | Fresh entry |
| Target recorded, equal to `NewModelID` | none | Resume; foreign vectors are a crash's orphans and are deleted |
| Target recorded, another model | that target | Progress reset (when `done > 0`), fresh entry, its vectors deleted as foreign |
| No target recorded, foreign vectors present | the foreign models | Progress reset (when `done > 0`), fresh entry, those vectors deleted |
| No target recorded, no foreign vectors | none | Resume |

Only a row with no recorded target falls back to vector evidence, sound
because the engine is the only writer of non-active vectors. The reset
(stage 0) commits before the foreign deletion (stage 1b, after the entry with
the gate up), so a crash in between finds `done = 0` and no key.

### Ordinary vector writes during the window

The superseded deletion removes every old-model vector, and only rows inside
the snapshot get one back, so no ordinary vector write may land while the row
is in progress:

- **The store refuses them.** `WriteEmbedding` and `WriteChunk` read the row
  inside their own `IMMEDIATE` write transaction (`UpgradeInProgressTx`) and
  refuse with `store.ErrUpgradeInProgress`, `WriteChunk` the whole write, so
  neither the entry's row write nor the flip can commit between the check and
  the write. `WriteUpgradeEmbeddings` and deletions are not gated. A missing table or
  row reads as no upgrade; any other read failure fails the write.
- **The workers hold.** Before each claim `writeModel` reads the row; while
  it is in progress the worker claims nothing and idles one poll interval,
  spending no chunker or embedder call. Otherwise it reads the active model
  afresh.
- **A refusal mid-attempt is not a failure.** `ErrUpgradeInProgress` or
  `ErrModelInactive` sends the row back to pending in place (`heldWrite`,
  `RetryPending`) with no backoff, failure count or log line, keeping the
  chunker's verdicts; chunks written earlier committed before the gate, so
  the second snapshot covers them. The attempt counts as work with empty
  `Stats` (and toward `DrainN`'s `n`), so the loop checks again at once.
- **The gates come before the text check.** After the upgrade and
  active-model checks, in the same transaction, `WriteEmbedding` writes only
  while the item holds the embedded text, and `WriteChunk` only while every
  constituent holds its text and metadata and the thread grouping generation
  has not moved; otherwise each reports a skip, with no error. A gate refusal
  returns its error whatever the items hold. What the workers do with a skip
  is in [ingester-chunk-worker.md](ingester-chunk-worker.md#failures-and-retries).
- **The backlog drains when the window closes**, under the new model after
  the flip or the unchanged one after a cancel, with no restart.

---

## 5. Flip, nothing to flip, and cancel

### The flip

`Flip` is one transaction over real tables:

1. Read the active model; absent or empty is an error (a startup ordering
   bug).
2. If it already equals the target: delete the upgrade row, conditionally
   start the Topic phase, commit, and return `ErrNothingToFlip` (wrapped).
3. If it is not the expected old model: roll back with an error (wrong
   direction).
4. Otherwise set the active model to the target, delete the upgrade row,
   conditionally start the Topic phase, and commit.

The conditional write changes `topic_embedding_state` only when it records
`message_upgrade` for the target: it sets `topic_reembed` and increments the
phase number, keeping every other field; a storage failure aborts the whole
transaction. It is the engine's only Topic-table write, and waits for no
Topic work, lease or spacing, changes no Topic value, index or vector, and
emits no Topic transaction record
([topics-storage.md, The current Topic model](topics-storage.md#the-current-topic-model)).

vec0 is not touched inside the flip, because its writes are not relied on
for transactional atomicity; old vectors sit unscored until the separate
deletion. The nothing-to-flip check comes first, so a reached target never
reads as a wrong direction.

### Nothing to flip

`ErrNothingToFlip` means the row is already cleared (any matching Topic phase
start included) and the active model untouched; `Run` treats it as success.
It is defensive: a real rollback routes to cancel. It must not run
`DeleteSupersededVectors`, because the "old" model may be the active one; it
runs `OrphanCleanup` instead, logging any failure.

### Cancel

`CancelPendingUpgrade`:

1. `Clear()` the row, lifting the gate and releasing the workers.
2. Delete every non-active vector: the abandoned target's partial re-embed.

It returns the model IDs it deleted. A step-2 failure wraps
`ErrAbandonedVectorsNotDeleted` with the IDs deleted so far (the cancel took
effect); any other error means nothing changed. Clearing first is the
crash-safe order: after step 1 the next start routes to normal and orphan
cleanup finishes step 2; before it, the next start cancels again.

---

## 6. Deferred deletion and orphan cleanup

Every vector deletion is by model ID (`DeleteEmbeddingsByModel`) and
idempotent:

- **`DeleteSupersededVectors(old)`** runs right after a committed flip; a
  failure is logged and `Run` still returns `nil`. Orphan cleanup finishes it
  at the next start; a config changed back re-embeds over the leftovers by
  row key, and a third model deletes them as foreign.
- **`OrphanCleanup`** deletes every non-active vector, at every normal start
  and after nothing to flip; with no active model it does nothing.
- **Foreign deletion** (stage 1b), on the upgrade and resume routes.

A leftover non-active vector is never scored, so orphan cleanup and
superseded deletion failures are logged and never end a start or run.
Foreign deletion comes before the flip, so its failure ends the run.

---

## 7. Crash safety

What the next start does after a crash, with `model_config.yaml` unchanged
(a changed config is routed by §2).

| Crash or halt point | Durable state left | Next start routes | Outcome |
|-------------|--------------------|-------------------|---------|
| First-run init, after the active-model write | Active model set, no row | Normal | Nothing else to do |
| Upgrade route, before the entry commits | No row; Topic start record may be committed | Upgrade | Starts afresh; Topic reconciliation keeps a matching start record |
| After stage 0's reset, before the entry | Row in progress, `done = 0`, no key, abandoned target | Resume | Fresh entry; abandoned vectors deleted as foreign |
| Entry, between its first row write and the rewrite | Row with the new target and the first snapshot's counts (and saved key) | Resume | The entry snapshots and counts again with the gate up |
| After the entry, before foreign deletion | Row with the new target | Resume | Stage 1b deletes the same foreign vectors |
| Inside a batch's transaction | Batch rolled back; progress as last saved | Resume | Resumes after the saved key |
| After a batch committed, before its progress write | Batch written; progress of the batch before | Resume | Redoes that batch idempotently |
| Embed failure in the re-embed (`HaltError`) | Progress as saved | Resume | Resumes after the saved key; this process exits non-zero |
| Re-embed complete, before or during the coverage check (crash or `HaltError`) | `done = total`; any committed check batches | Resume | Nothing to re-embed but entries created since; the check re-embeds what is still missing; flips |
| Coverage check complete, before the flip commits | Every surviving entry has a `NewModelID` vector | Resume | The check finds nothing unless an item was edited since; flips |
| After the flip commits, before superseded deletion | New active model, no row, old vectors; matching Topic record in `topic_reembed` | Normal | Orphan cleanup deletes old vectors; Topic reconciliation keeps the phase |
| Nothing to flip, after the clear commits | No row; matching Topic record in `topic_reembed` | Normal | Orphan cleanup; Topic reconciliation keeps the phase |
| Cancel, before the clear commits | Row still set | Cancel | Cancels again |
| Cancel, after the clear | No row, non-active vectors | Normal | Orphan cleanup deletes them |

The gate and the active model change only in committed real-table
transactions, so no crash leaves them out of step, and every vector step
rewrites by key or deletes by model, so redoing one is harmless. Every resume
continues at the first entry the pass has not reached, with `done`
recounted; the coverage check always runs before the flip.

---

## 8. Invariants

Changes to routing, serve's route handling, the engine, the ordinary vector
writes or the embed and chunk workers must preserve these:

1. Only first-run initialization and the flip set the active model.
2. The flip is one real-table transaction and never touches vec0; vector
   deletion is a separate idempotent step after it.
3. Vectors are written before progress: `done` and the key advance only
   after their batch committed, and only `SetInProgressAt` saves a key, with
   its target.
4. Every surviving entry of the pass has a `NewModelID` vector before the
   flip, apart from the gaps in §4.
5. An upgrade vector lands only for an entry that still holds the embedded
   text, and never under the active model.
6. Nothing is written or deleted before `Run`'s active-model check.
7. The entry writes `in_progress` and `target_model` in one statement. Saved
   progress is reused only toward its recorded target, or a target-less row
   judged by its vectors; it is reset before abandoned vectors are deleted.
8. Cancel clears the row before deleting vectors; nothing to flip never runs
   the superseded deletion.
9. The `upgrade_state` row is the only upgrade gate; only the availability
   probes read an unreadable row as no upgrade.
10. No ordinary vector write lands while an upgrade is in progress, and the
    pass's caps come from a snapshot taken with the gate up.
11. The embed and chunk workers never cache the active model, and the
    upgrade and active-model gates come before every text, metadata and
    generation check.
12. The engine and orphan cleanup recover no panics
    ([engineering-best-practices.md, Error handling](engineering-best-practices.md#error-handling)); the
    durable state makes the next start safe.

---

## 9. How it is verified

The tests are in `internal/startup/`, `internal/upgrade/`, `internal/availability/`, `internal/store/`, `internal/worker/`, `cmd/recall/serve_*_test.go` and `test/acceptance/upgrade_*_test.go`.
