# Model upgrade: startup routing and the upgrade engine

Scope: how `recall serve` decides at startup what to do about the embedding
model, how it acts on that decision, how the upgrade engine moves the
corpus from the active model to the configured one, and how the ordinary
vector writes wait out the window, with the crash safety of each step and the
invariants that hold it together. Operator steps, the log
lines an operator sees and the rollback procedure are in the
[upgrade runbook](../operator/upgrade-and-availability.md);
what status, queries and ingest report during the window is in
[Availability semantics](../operator/availability.md);
what connector ingest does during the window is in
[ingester.md §2](ingester.md#2-the-upgrade-window). None of that is repeated
here.

The query and vector-write rules below concern messages; Topic model reads
and search are in [topics-storage.md §10](topics-storage.md#10-storage-and-isolation) and
[topics-search.md §25](topics-search.md#25-internal-semantic-and-hybrid-search). The flip's conditional
Topic state write is described in §5 below.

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
| `internal/store/embeddings.go`, `chunks.go` | The ordinary vector writes (`WriteEmbedding`, `WriteChunk`) and their upgrade gate, `ErrUpgradeInProgress`; `entryHoldsText`, the write-time text check of `WriteEmbedding` and `WriteUpgradeEmbeddings`; `WriteChunk`'s constituent text and metadata check (`verifyChunkConstituents`) and its thread grouping generation check, both after the gate |
| `internal/worker/embed.go`, `chunk.go` | The embed and chunk workers: `writeModel` (hold, or the active model, before each claim) and `heldWrite` |

---

## 1. Durable state

The message engine uses three pieces of database state. The flip also writes
the Topic bookkeeping singleton (§5).

- **The active model**: the `active_embedding_model_id` row of
  `service_metadata`. Every message query's KNN filter scores only vectors under it
  (`store.KNNSearch` is the single construction site), and the ordinary
  vector writes (`WriteEmbedding`, and `WriteChunk` for a new chunk) refuse
  any other model. Exactly two
  production code paths set it: first-run initialization in `DecideStartup`
  and the flip transaction.
- **The upgrade-state row**: the `upgrade_state` table holds at most one row
  (`id = 1`). Its presence with `in_progress = 1` means an upgrade is in
  progress. It is the upgrade gate: status, the query gate and the ingest
  gate all read it, in serve and in one-shot CLI commands alike, so the gate
  holds across processes and across restarts. The ordinary vector writes
  read it inside their own transaction and refuse while it is in progress,
  and the embed and chunk workers read it before each claim
  ([Ordinary vector writes during the window](#ordinary-vector-writes-during-the-window)).
- **Vectors**: rows of the `embeddings` vec0 table, keyed
  `kind:id:model_id`. Vectors of two models for the same item or chunk sit
  at different keys and coexist; that is what lets the engine build the new
  model's index beside the live one.

### The `upgrade_state` row

| Column | Meaning |
|--------|---------|
| `id` | Always 1 (`CHECK (id = 1)`); the row is a singleton |
| `in_progress` | 1 while an upgrade is in progress |
| `done` | Entries of the pass the re-embed loop is done with and has saved: each re-embedded, or skipped by its batch's write because it was edited or deleted after its text was read (§4). A count, not a position. A resume with a resume key recounts it at entry as the surviving entries at or below the key (§4), so it can come out lower than the saved value. Only a row with no key is resumed by treating `done` as a position |
| `total` | Items plus chunks within the entry snapshot, the one taken once the gate is up (§4) |
| `target_model` | The model the upgrade is heading to, recorded at entry; NULL when the row was written before the column existed |
| `resume_item_id` | The resume key's item half: the ID of the last item the pass re-embedded or skipped, 0 if none. NULL on a row with no key |
| `resume_chunk_id` | The resume key's chunk half: the ID of the last chunk the pass re-embedded or skipped, 0 if none (the pass has not reached the chunks). NULL on a row with no key |

The resume key is a pair of high-water marks: the pass is done with every
item at or below `resume_item_id` and every chunk at or below
`resume_chunk_id`, and a resume continues above both. Item and chunk IDs are
`AUTOINCREMENT` and never reused, so no entry can later appear at or below
the key. Two kinds of entry can sit below it with no vector under
`target_model`: an item edited after or while it was re-embedded, and an
entry a positional seek skipped; the coverage check (§4) re-embeds both
before the flip. The reader reports a key only when both columns are
non-NULL. A row has no key when `SetInProgressFor` or `SetInProgress` wrote
it last, and when it was written before the key columns existed.

Writers, all in `availability.UpgradeStateSQLWriter`:

- `SetInProgressFor(target, done, total)` rewrites the whole row, target
  included and no resume key, in one statement. The engine's entry calls it
  on a fresh entry and on a resume of a row with no key, so the target is
  recorded in the same transaction that sets `in_progress`.
- `SetInProgressAt(target, done, total, key)` rewrites the whole row with the
  resume key as well, in one statement. The re-embed loop calls it after each
  committed batch, and the entry on a resume with a saved key, so a key is
  never saved apart from the progress and target it belongs to.
- `SetInProgress(done, total)` updates the counters, keeps the recorded
  target and clears the key. Only the engine's progress reset (stage 0) uses
  it.
- `Clear()` deletes the row. Cancelling a pending upgrade uses it.
- `Flip` deletes the row itself, inside its own transaction (§5).

Schema and migration: the table is not one of the store's numbered
migrations. Every write runs `EnsureUpgradeStateSchema` inside the
transaction of that write: it creates the table when absent and adds each
column an older table lacks (`target_model`, `resume_item_id`,
`resume_chunk_id`). Store transactions begin `IMMEDIATE`, so the column
checks and the `ALTER`s run under the write lock and two processes cannot
both add a column. The reader never migrates: a missing table or row reads as
no upgrade, and a table without the later columns reads without them, a
missing `target_model` as an empty target and missing key columns as no key,
the same as NULL ones. That keeps `recall status`, which opens the database
read-only, working against any database. The DDL, table and column names
live only in `upgrade_schema.go`; nothing else spells them.

---

## 2. Startup routing

`DecideStartup` runs in serve after `model_config.yaml` has been accepted and
the model probe has either confirmed it or given an indeterminate result
(a refusal there exits before the database is touched; see
[Configuration refusal cases](../operator/upgrade-and-availability.md#configuration-refusal-cases)),
after the store is open and the deployment resolved, and before the
connector scheduler and the MCP host start. Its inputs are the
configured model ID, the recorded active model and the `upgrade_state` row.

A backend that cannot be reached, or no resolved embedder client, gives an
indeterminate probe (`config.ErrProbeUnreachable`); it supplies no model or
dimension verdict. A valid explicit config is still mandatory. Serve can
route normal, first-run and cancel starts into the runtime's degraded path;
first-run initialization uses the declared model, with no invented fallback.
If resolution and config validation both fail, the original resolver error
and its priority are preserved. A reachable backend's definitive model or
dimension mismatch refuses startup. Upgrade and resume stop before the host starts when
no embedder resolves, because the engine cannot run without one.

Routing does not hold back the runtime's message background workers.
`serve.OpenRuntime`, which opens the store, also starts them (embed, chunk,
summary, edit-propagate and delete-propagate, each when its dependencies
resolve), so they are running before `DecideStartup` and keep running on
every route, through the whole upgrade window. The propagate workers delete
items and chunks throughout, and an edited item's vectors under every model
(see [The coverage check](#the-coverage-check)). The embed and chunk
workers, which write ordinary vectors (`WriteEmbedding` for an item,
`WriteChunk` for a new chunk), hold while the row is in progress: they claim
nothing until the flip or a cancel removes it
([Ordinary vector writes during the window](#ordinary-vector-writes-during-the-window)).

Topic background work starts separately, after routing, through
`Runtime.StartTopicBackground`: it reconciles the durable Topic model before
starting clean-up and the expired-lease sweep, then vector passes in every
serve, then the Topic embed worker when an embedder resolved. The passes
share clean-up's message-upgrade hold and recheck their durable phase guards;
their eligibility and restart rules are in
[topics-embedding.md, Vector-pass store APIs](topics-embedding.md#vector-pass-store-apis).
The embed worker embeds new and pending values with
the recorded incoming model during the message upgrade; key-change work is
suspended, and backlog-state and failed backlog members wait for its
[Topic re-embed phase](topics-embedding.md#the-topic-re-embed-phase) after the flip. A reconciliation failure is
fatal before the host starts; without a resolved embedder it performs no
reconciliation. On upgrade and resume it records the incoming model before
`upgrade.Run` is launched; the engine never waits for that write. Other routes
reconcile against the durable active model, after a cancel's clear commits.
The record's rules are in
[topics-storage.md, The current Topic model](topics-storage.md#the-current-topic-model).

| `upgrade_state` row | Recorded active model | Route (`startup.Kind…`) | Reason |
|---------------------|-----------------------|-------------------------|--------|
| In progress | Set and equal to the configured model | `KindCancelUpgrade` | The operator reverted the config mid-upgrade. Cancel abandons the pending target and continues serving on the active model, which only the flip can change. Applies whatever target the row recorded. |
| In progress | Anything else (differs from the configured model, or unset) | `KindResumeUpgrade` | An interrupted upgrade owns the routing. The engine, not the router, decides whether the saved progress is reusable: it resumes toward the recorded target and restarts from 0 when the config names a third model (§4). |
| Absent | Unset | `KindFirstRunInit` | Nothing has ever been embedded. `DecideStartup` records the configured model as the active one. This is initialization, not an upgrade: no upgrade state is written. |
| Absent | Equal to the configured model | `KindNormalStartup` | Config and database agree. |
| Absent | Differs from the configured model | `KindUpgrade` | The operator changed the model. |

Rules of the decision:

- **The row is checked first.** An in-progress row decides between cancel and
  resume whatever else holds; first-run, normal and upgrade are reached only
  without one.
- **Deciding the resume-versus-restart question in the engine** keeps the
  upgrade gate up throughout a restart toward a third model: the row is never
  cleared and re-created.
- **`DecideStartup` only decides.** First-run initialization's active-model
  write is its one write. Cancelling is serve's step.
- **Errors surface.** A failure to read the row or the active model, or to
  record the first-run active model, is returned and serve exits non-zero.
  This differs from the availability probes behind status and the query and
  ingest gates, where an unreadable row reads as no upgrade: routing never
  guesses.
- A row in progress with no recorded active model routes to resume, and the
  engine's precondition (§4) then refuses it. Normal operation never produces
  that state.

---

## 3. How serve acts on each route

| Route | Serve's action | Fatal (exit non-zero) | Logged, serve continues |
|-------|----------------|-----------------------|-------------------------|
| Normal | `upgrade.OrphanCleanup` (§6) | — | Orphan cleanup failure |
| First-run init | Nothing further | — | — |
| Cancel | `upgrade.CancelPendingUpgrade` (§5), then a log line built by `cancelledUpgradeSummary` | A cancel error that does not wrap `ErrAbandonedVectorsNotDeleted`: the row is still set, and the next start routes back here | An error wrapping `ErrAbandonedVectorsNotDeleted`: the cancellation took effect, and the next start's orphan cleanup deletes the leftovers |
| Upgrade, resume | Launch `upgrade.Run` in a goroutine, concurrently with the host | No embedder resolved: a valid config alone cannot run the engine | — |
| Unrecognized kind | — | Always | — |

A `DecideStartup` error is fatal before any route is taken. Every fatal exit
above happens before the host starts, so nothing has served.

`cancelledUpgradeSummary` names the target the row recorded and says whether
its partial vectors were deleted, there were none (no re-embed batch had
committed), or not all were deleted. For a row with no recorded target it
names the target from the model IDs `CancelPendingUpgrade` deleted. The
exact lines are in the runbook's
[rollback section](../operator/upgrade-and-availability.md#during-the-upgrade-return-to-the-old-model).

### The upgrade path

Upgrade and resume set `isUpgradePath`. Cancel does not: by the time serve
continues past it the row is cleared, so it proceeds like a normal start.
On the upgrade path:

- **The surfaces are up during the window.** The host starts in its own
  goroutine and answers status; queries and ingest are refused by the
  availability gate, which reads the row.
- **The engine goroutine is tracked by the teardown**, so the store never
  closes under it
  ([The store closes after its writers stop](ingester.md#serve-posture-the-store-closes-after-its-writers-stop)).

`Run`'s result reaches serve's main select once:

| `Run` returns | Serve |
|---------------|-------|
| `nil` (flipped, or nothing to flip) | Logs `recall serve: upgrade complete`, keeps serving |
| `*HaltError` (embed backend failure) | Logs `upgrade halted`, shuts down, exits non-zero |
| Any other error | Logs `upgrade failed ...; shutting down`, shuts down, exits non-zero |

`Run` returns an error only before the flip commits, so the active model is
unchanged. With `model_config.yaml` unchanged, the next start routes back
into the upgrade: to resume when the row is set (written by this run's entry
or an earlier one), and otherwise to upgrade, since the active model still
differs from the configured one (a fresh upgrade that failed before its
entry committed leaves no row). The engine's error takes precedence over a
host error as the exit cause. Exiting rather than idling is
deliberate: a process that cannot finish the upgrade never sits refusing
every query with no sign of failure.

Once the flip commits the upgrade is complete, so `Run` returns `nil`
whether or not the superseded deletion after it succeeds (§6): the window is
over and serve keeps serving on the new model.

---

## 4. The upgrade engine

`upgrade.Run(deps, Params{OldModelID, NewModelID})` is the single entry
point. Serve passes the recorded active model as `OldModelID` and the
configured model as `NewModelID`. Its stages run in this order:

| Stage | What it does | Durable writes |
|-------|--------------|----------------|
| Precondition | Reads the active model. Refuses with an error unless one is recorded and it equals `OldModelID` | None |
| 0. Progress ownership | Reads the row and lists foreign model IDs (vectors under neither `OldModelID` nor `NewModelID`). When `abandonedTargets` names an abandoned target and `done > 0`, resets `done` to 0 and clears the key | `SetInProgress(0, total)` |
| 1. Entry | `EnterUpgradeMode`: captures the snapshot, counts the corpus, decides fresh or resume, writes the row (the gate), then captures, counts and takes `done` again | `SetInProgressAt(NewModelID, done, total, key)` on a resume with a saved key, else `SetInProgressFor(NewModelID, done, total)`; written again, the same way, only when the second snapshot changes `done` or `total` |
| 1b. Foreign deletion | Deletes every foreign model's vectors | Vector deletes |
| 2. Re-embed | `ReEmbed` over the entries after the resume position, counting `done` up to `total` | Vector batches, then `SetInProgressAt(NewModelID, done, total, key)` per batch |
| 2b. Coverage check | `CoverMissing`: re-embeds every entry of the pass that has no vector under `NewModelID` | Vector batches only; no progress |
| 3. Pause seam | Blocks while `RECALL_UPGRADE_PAUSE_BEFORE_FLIP` names a file that does not exist yet (acceptance tests only; unset in production) | None |
| 4. Flip | `Flip(OldModelID, NewModelID)`: one transaction (§5) | Active model, upgrade row and conditional Topic phase start |
| 5. Superseded deletion | `DeleteSupersededVectors(OldModelID)` | Vector deletes |

### The precondition

Stage 0 treats every vector under neither model as foreign and stage 1b
deletes it, both before the flip's own direction check runs. A run whose
`OldModelID` is not the active model (active A, old B, new C), or one with no
active model at all, would therefore delete the live index. `Run` refuses
both before writing or deleting anything. Old and new both equal to the
active model is allowed and finishes as nothing to flip; current routing
never produces it, since the active model configured routes to cancel with
an in-progress row and to normal without one.

### Entry and resume

`EnterUpgradeMode` captures `MAX(id)` of `items` and `chunks` as snapshot
caps, then counts rows at or below them: `total` is items plus chunks. It
does both at every entry, fresh or resume, so the caps and `total` (and the
status built on it) reflect the corpus as it is at that entry. It resumes
only when the row is in progress with `done > 0` and its recorded target is
`NewModelID` or not recorded; otherwise it starts fresh with `done = 0` and
no key. A resume:

- **With a saved key** keeps the key and recounts `done` as the entries
  within the new caps at or below it: the items up to the lower of
  `resume_item_id` and the item cap, plus the chunks likewise. Those are the
  entries the pass is done with that still exist, so `total - done` is
  exactly the work left at entry, and `done` drops when entries below the key
  were deleted since it was saved. The recount runs after `total`'s, so a
  delete racing the two can only lower `done`.
- **Without a key** keeps the saved `done`, capped at `total`.

Either way it writes the whole row with `NewModelID` as the target
(`SetInProgressAt` on a keyed resume, `SetInProgressFor` otherwise), so a row
with no recorded target gains one at its first entry.

That write raises the gate, and the entry then captures the caps and counts
again. The pass uses the second snapshot's caps and `total`, and `done` is
taken again against that snapshot by the same rule (`entryDone`): 0 on a
fresh entry, the recount at or below the key on a keyed resume, the saved
count on a resume with no key, capped at `total` each time. Only when `done`
or `total` changed between the two snapshots is the row written again, by
the same writer as the first write, so a keyed resume keeps its saved key.
The second snapshot closes a race. A chunk the chunk worker created, or an
item stored and given its vector by the embed worker, after the first
snapshot but before the gate committed lies past the first caps with its
only vector under the old model. Left out of the pass, it would lose that
vector to the superseded deletion (§6) and have none under the new model,
and the coverage check, which walks only the pass, would not repair it. Once
the gate is up no ordinary vector write commits, so the second snapshot
takes in every row that can hold an old-model vector, for the re-embed and
the coverage check alike.

Within one run, rows created after the second snapshot are outside the pass.
None of them has a vector: no chunk is created while the gate is up, and
an item's embed row waits for the embed worker, which writes its vector
after the flip, under the new model
([Ordinary vector writes during the window](#ordinary-vector-writes-during-the-window)).
A resume captures new caps, so items created since the previous entry join
the pass, at the end of the item segment, which comes before every chunk.
The chunk segment does not grow between entries, since no chunk is created
while the gate is up.

An item inside the snapshot whose embed row is still pending is embedded
twice: by the re-embed, and again by the embed worker after the flip, which
rewrites the same row key. That costs extra work, not a wrong vector.

### Re-embed with saved progress

The enumerator walks items, then chunks, each in ascending ID within the
caps, with keyset pages and no read transaction held across pages. It is
positioned once, before its first entry:

- **A resume with a saved key: `ResumeAfter(key)`.** The next entry is the
  first item above `resume_item_id` or, past the items, the first chunk above
  `resume_chunk_id`: the first entry the pass has not reached. Because IDs
  are never reused, nothing that happens between runs moves it. An entry
  deleted below the key was already handled, and an entry created since the
  previous run's caps lies above the key, so it joins the pass in its
  segment.
- **A fresh entry** starts at the beginning of the stream.
- **A resume of a row with no key: `SeekTo(done)`.** Only a row written
  before the key columns existed, and not advanced by a batch since, has
  progress and no key. The seek skips the
  first `done` entries of the stream as it stands at this entry (an `OFFSET`
  query), so it lands on the first entry not yet re-embedded only if nothing
  below that position was deleted, and no item created, since `done` was
  saved. The coverage check re-embeds whatever it skipped. The first batch
  saves a key, and the row resumes by key from then on.

`ResumeKey()` returns the key that covers every entry emitted so far: the ID
of the last item and the last chunk emitted, starting from the position
`ResumeAfter` or `SeekTo` set. Unlike the page cursors it never runs ahead to
the end of a loaded page.

Chunks are re-embedded from their stored `chunk_text`; the chunker is never
called. Each batch (at most 32 texts, `MaxBatchSize`) goes:

1. Embed the batch. Any embed failure, or a vector count that does not match,
   returns a `*HaltError` carrying the saved `done`; nothing was written.
2. `store.WriteUpgradeEmbeddings(NewModelID, batch)`, each entry carrying
   the text it was embedded from: one transaction. It reads the active model
   inside the transaction and refuses a write under it
   (`ErrUpgradeModelIsActive`) or with none recorded. Then, per entry, it
   reads the entry's current text (`items.text`, or a chunk's
   `chunk_text`) and writes the vector, a delete then insert by its full
   row key, only if the row still exists and holds exactly the embedded
   text. Any other entry is skipped, its row key left untouched, and
   counted. A failure rolls the whole batch back and is returned as a plain
   error, not a halt.
3. Only then `SetInProgressAt` with `done + len(batch)` (skipped entries
   included), `total` and `ResumeKey()`: progress, key and target in one
   statement.

So neither `done` nor the key ever covers an entry whose batch did not
commit. A crash between steps 2 and 3 leaves the batch written and the saved
key before it; the resume continues after that key, redoes that one batch,
and the row-key delete then insert makes the redo idempotent. The loop is
sequential by design, which keeps `done` and the key monotonic while it
runs.

**Why the write checks the text.** The enumerator reads a page of entries
(up to 256, several batches) before their batches are embedded and written,
so an edit (`store.PropagateEdit`) or a delete (`store.PropagateDelete`, or
a chunk either one dissolves) can land between an entry's read and its
write. Writing anyway would leave a `NewModelID` vector of the old text
under a surviving ID, which the coverage check would take as covered, or an
orphan `NewModelID` vector for a deleted entry, which survives the flip
because orphan cleanup removes only non-active models. Store transactions
begin `IMMEDIATE`, so the text check and the write are serialized against
the propagations: each one either committed before the text check read the
row, or commits after the write and deletes the vector itself. A skipped
entry is left as it would be had the edit or delete landed just after its
write: a deleted entry needs no vector, and an edited item has none under
any model and is re-embedded from its current text by the coverage check
(an edit that lands before the write also lands before the check lists the
`NewModelID` vectors). The pass is therefore done with a skipped entry, and
`done` and the key cover it like any other. The texts are compared in Go,
not in SQL, so the comparison does not depend on the column's collation or
storage class. A chunk's `chunk_text` is never updated in place, so every
chunk skip is a deleted chunk. At the end of the pass the loop logs one line
with the number of entries it skipped, only when it skipped any (the line is
in the runbook's
[During the upgrade window](../operator/upgrade-and-availability.md#during-the-upgrade-window)).

Stage 2's embed calls, and the coverage check's, pass serve's embedder gate,
which serve supplies through `EngineDeps.EmbedGate` (optional: nil means
ungated). Each batch is one embedding stretch: it opens once the batch is
enumerated and closes after step 3 (so it encloses the write and its text
re-check), or earlier on a halt, error or cancellation. The batch's embed call in step
1 first waits for admission as one message batch of the batch's texts, and
that gate batch completes as soon as the embed call returns, before the
re-check and the write. A gate wait ended by the context's cancellation
returns the context's error, never a `*HaltError`. Entry, the flip, the
superseded and foreign deletions and orphan cleanup make no embed call and
never touch the gate
([ingester §1j, What serve runs](ingester.md#what-serve-runs),
[topics-embedder-gate.md, The embedder gate](topics-embedder-gate.md#the-embedder-gate)).

Stage 2 is skipped when `done >= total` (an empty corpus, or a resume of a
completed pass); the run goes on to the coverage check. When
`OldModelID == NewModelID` (the store would refuse the writes) stage 2 and
the coverage check are both skipped and the run goes straight to the flip.

### The coverage check

The flip makes `NewModelID` active and the superseded deletion then removes
every `OldModelID` vector, so an entry of the pass with no `NewModelID`
vector at the flip, and no queued work to write one after it, is left with
no vector at all. `CoverMissing` (stage 2b) runs after stage 2, including
when stage 2 had nothing to do, and before the pause seam:

1. Lists the IDs of every item and chunk vector under `NewModelID`
   (`store.EmbeddingIDsByModel`): one pass, for both kinds, over vec0's
   `embeddings_rowids` shadow table, the table `KNNSearch`'s candidate filter
   reads (pinned by `TestVec0RowidsShadowTableMirrorsRowKeys`). A suffix test
   on `":" + NewModelID` narrows the row keys read; the model decoded from
   each key decides, so another model whose ID ends in that suffix is not
   counted. The IDs are held in memory, one integer per vector.
2. Walks only the IDs of the pass: items, then chunks, each ascending within
   this run's caps (the entry's second snapshot, taken with the gate up), in
   keyset pages. For each page it loads the text of just the entries with no
   `NewModelID` vector; an entry deleted between its ID page and that load
   is skipped.
3. Re-embeds those entries in batches through the same steps 1 and 2 as the
   re-embed loop, so it writes through `WriteUpgradeEmbeddings`, which the
   upgrade gate does not refuse, and the write skips an entry edited or
   deleted between step 2's text load and its batch's write. Each batch
   passes serve's embedder gate as the re-embed loop's do
   ([Re-embed with saved progress](#re-embed-with-saved-progress)): one
   stretch that closes after the batch's write and its re-check, and one
   admitted message batch that completes when the embed call returns. The ID
   walk and the text reads run outside the gate.

It writes vectors only, never progress. An embed failure returns a
`*HaltError` carrying the saved progress, another failure a plain error;
batches committed before either stay committed. Its count is the vectors it
wrote; skipped entries are not in it. It logs one line with the count only
when it re-embedded anything, and one line with the number it skipped only
when it skipped any (both lines are in the runbook's
[During the upgrade window](../operator/upgrade-and-availability.md#during-the-upgrade-window));
when nothing was missing it reads no text and makes no embed call.

Because the write skips stale entries and an edit deletes the item's
vectors, every `NewModelID` vector the check lists is of its entry's
current text, so a listed vector means the entry is covered. It repairs the
two cases the keyed pass leaves behind:

- **An item edited during the window.** Edit propagation
  (`store.PropagateEdit`) deletes the item's vectors under every model and
  the item keeps its ID, so an item edited after it was re-embedded, or
  while it was (its write skipped it), sits below the key with no
  `NewModelID` vector. The edit's queued re-embed would restore it only
  after the flip, since the embed worker holds through the window; the
  check has it in place at the flip.
- **Entries a positional seek skipped** on a resume of a row with no key.

Known gaps, both closed after the flip by the embed and chunk workers, which
claim nothing while the row is in progress, have their ordinary vector
writes refused by the store in that window, and from the flip on write under
the new active model
([Ordinary vector writes during the window](#ordinary-vector-writes-during-the-window)):

- **An item edited after the check lists the `NewModelID` vectors and before
  the flip commits** has no vector at the flip, never one of its old text,
  unless the check reads its text after the edit and so re-embeds the new
  text. Edited between the check's read of its text and its batch's write,
  it is skipped by the write and counted in the check's skip line. Edited
  after the check listed its vector, or after the check's own write, it
  loses that vector, and nothing is logged. In every case the edit's queued
  re-embed drains after the flip and writes it under `NewModelID`, and the
  chunks the edit dissolved are re-chunked then too: the item is without a
  vector only from the edit until that re-embed, as after any edit, and
  queries are refused until the flip anyway.
- **Entries created after this run's caps** are outside the pass, and so
  outside the check. The caps are taken once the gate is up
  ([Entry and resume](#entry-and-resume)), so these entries have no
  `OldModelID` vector to lose, and the workers write theirs after the flip,
  under `NewModelID`.

### A third model mid-upgrade

When the config names a third model (neither the active model nor the
upgrade's target), the saved `done` and key cover entries embedded under
another model. Resuming from them would skip every entry they cover, none of
which has a vector under `NewModelID`. `abandonedTargets` decides whose
progress the row holds:

| Row | `abandonedTargets` | Effect |
|-----|--------------------|--------|
| Not in progress | none | Fresh entry |
| Target recorded, equal to `NewModelID` | none | Resume. Foreign vectors are a crash's orphans and are deleted |
| Target recorded, another model | that target | Progress reset (when `done > 0`), fresh entry, its vectors deleted as foreign |
| No target recorded, foreign vectors present | the foreign models | Progress reset (when `done > 0`), fresh entry, those vectors deleted |
| No target recorded, no foreign vectors | none | Resume |

A recorded target is compared directly and vectors play no part. Only a row
with no recorded target falls back to vector evidence, which is sound
because, while an upgrade is in progress, the engine is the only writer of
non-active vectors (under its target), and every entry deletes foreign ones.
Foreign vectors beside saved progress therefore mean it was made toward that
foreign model.

Ordering: the progress reset (stage 0) commits before the foreign vectors are
deleted (stage 1b), and the deletion runs after the entry, with the gate
already up. A crash in between finds `done = 0` and no key, never stale
progress with the vectors it counted gone.

### Ordinary vector writes during the window

Until the flip the active model is the old one, and the superseded deletion
(§6) removes every vector under it. Only rows inside the snapshot get a
vector back from the re-embed or the coverage check; a chunk created during
the window lies past it, so a vector written for it under the old model
would leave it with none under the new model. No ordinary vector write
therefore lands while the row is in progress:

- **The store refuses them.** `WriteEmbedding` and `WriteChunk` read the row
  inside their own write transaction (`availability.UpgradeInProgressTx`) and
  refuse with `store.ErrUpgradeInProgress` while it is in progress.
  `WriteChunk` refuses the whole write, so no chunk is created. Store
  transactions begin `IMMEDIATE`, so neither the entry's row write nor the
  flip can commit between the check and the write. `WriteUpgradeEmbeddings`
  and every deletion are not gated. A missing table or row reads as no
  upgrade; any other read failure fails the write.
- **The workers hold.** The embed and chunk workers never cache the active
  model. Before each claim, `writeModel` reads the row through the same
  `UpgradeStateReader` the status, query and ingest gates use. While it is
  in progress the worker claims nothing and idles one poll interval, so the
  chunk worker spends no chunker or embedder call on chunks the store would
  refuse. Otherwise it reads the active model afresh and writes under it. A
  worker started on the resume or cancel route holds from its first attempt.
- **A refusal mid-attempt is not a failure.** An attempt that passed the
  check before an upgrade entered gets `ErrUpgradeInProgress`; one that read
  the old model before a flip committed gets `ErrModelInactive`. Either way
  (`heldWrite`) the row goes back to pending in place (`RetryPending`), with
  no backoff, no failure counted and no log line, and the chunk worker keeps
  the verdicts the chunker gave the attempt. Chunks the attempt wrote before
  the refusal stay: they committed before the gate, so the entry's second
  snapshot covers them. The attempt counts as work with empty `Stats` (and
  toward `DrainN`'s `n`), so `runLoop` and `Drain` check again at once
  instead of idling: after `ErrUpgradeInProgress` the check holds (the loop
  idles, `Drain` ends with the row pending); after `ErrModelInactive` it
  reads the new model and the row is written in the same drain.
- **The gates come before the text check.** After the upgrade and
  active-model checks, in the same transaction, `WriteEmbedding` writes
  only while the item still holds the text it was embedded from, and
  `WriteChunk` only while every constituent does and still holds the
  metadata it was read with, and its (source, scope)'s thread grouping
  generation has not moved; otherwise each writes nothing and reports a
  skip, with no error. A write the gates refuse returns their error
  whatever the items hold or the generation says, so the worker retries
  it and reads the items again then. What the workers do with a skip is
  in [ingester.md](ingester.md#failures-and-retries).
- **The backlog drains when the window closes.** Embed and chunk rows wait
  through the window. After the flip, the workers' next check reads the new
  active model, so they write under it with no restart. After a cancel (§5)
  the row is gone and they write under the unchanged active model.

---

## 5. Flip, nothing to flip, and cancel

### The flip

`Flip` is one transaction over three real tables:

1. Read the active model. An absent or empty row is an error (a startup
   ordering bug).
2. If the active model already equals the target: delete the upgrade row,
   conditionally start the Topic phase as below, commit, and return
   `ErrNothingToFlip` (wrapped).
3. If the active model is not the expected old model: roll back with an error
   (routing chose the wrong direction).
4. Otherwise set the active model to the target, delete the upgrade row and
   conditionally start the Topic phase, then commit.

The conditional write changes `topic_embedding_state` only when it records
`message_upgrade` for the target: set `topic_reembed` and increment the phase
number, preserving every other field. A nonmatching record is untouched; a
storage failure aborts the whole transaction, leaving active model, upgrade
row and Topic state unchanged. This is the engine's only Topic-table write.
It waits for no Topic work, owner lease or batch spacing and changes no Topic
value, index or vector. The transaction belongs to the message path and emits
no Topic transaction record; the shared bookkeeping rules are in
[The current Topic model](topics-storage.md#the-current-topic-model).

The vec0 table is neither read nor written inside it, because vec0 writes are
not relied on for transactional atomicity. The old model's vectors are
deleted afterwards, in a separate, idempotent step. Until then they sit under
a non-active model ID, so no query scores them.

The nothing-to-flip check comes before the direction check, so a target
already reached never reads as a wrong direction.

### Nothing to flip

`ErrNothingToFlip` means the upgrade is finished: the row is already cleared
and committed, including any matching Topic phase start, and the active model
is untouched. `Run` treats it as success. It is defensive: a real config
rollback routes to cancel. A restart after a committed flip routes to normal,
where Topic reconciliation handles any outstanding phase start.
It must not run `DeleteSupersededVectors`, because the "old" model it would
delete may be the active one. It runs `OrphanCleanup` instead, which deletes
only non-active vectors; a failure there is logged, not returned.

### Cancel

`CancelPendingUpgrade` abandons an in-flight upgrade on the cancel route:

1. `Clear()` the row, which lifts the gate and releases the embed and chunk
   workers.
2. Delete every vector whose model is not the active one: the abandoned
   target's partial re-embed. This is the same deletion `OrphanCleanup` runs.

It returns the model IDs it deleted. Errors tell the two steps apart: a
step-2 failure wraps `ErrAbandonedVectorsNotDeleted` and returns the IDs
deleted before it (the cancellation took effect, so serve logs it and
continues); any other error means nothing changed (serve exits).

Clearing first is the crash-safe order. A crash after step 1 leaves no row,
so the next start routes to normal and its orphan cleanup finishes step 2. A
crash before step 1 commits routes back to cancel. Both steps are
idempotent.

---

## 6. Deferred deletion and orphan cleanup

Every vector deletion is by model ID (`DeleteEmbeddingsByModel`) and is
idempotent. Three passes exist:

- **`DeleteSupersededVectors(old)`** runs right after a committed flip, in
  the same process. The upgrade is complete once the flip commits, so a
  failure here is logged, not returned: `Run` returns `nil` and serve keeps
  serving (§3). The flip cleared the row, so with `model_config.yaml`
  unchanged the next start routes to normal and its orphan cleanup finishes
  the deletion. A config changed back to the old model routes to upgrade
  instead, and that re-embed rewrites the leftovers by row key; a config
  changed to a third model routes to upgrade too, and stage 1b deletes them
  as foreign.
- **`OrphanCleanup`** deletes every vector whose model is not the active
  one. It runs on the normal route at every start, and in the engine after
  nothing to flip. With no active model recorded it does nothing, since there
  is no reference to define an orphan against.
- **Foreign deletion** (stage 1b) is the engine's own pass, on the upgrade
  and resume routes.

A leftover non-active vector is never a correctness problem, because the KNN
filter never scores it. Cleanup is about reclaiming space and leaving one
model's vectors after an upgrade, so a failure of orphan cleanup or of the
superseded deletion is logged and never ends a start or a run. A failure of
foreign deletion does end the run: it comes before the flip, and `Run`
returns it (§3).

---

## 7. Crash safety

What the next start does after a crash at each point, with
`model_config.yaml` unchanged. (A config changed in between is routed by §2.
With a row in progress, a config naming the active model routes to cancel,
and one naming a third model routes to resume, which restarts from 0. With
no row, a config naming the active model routes to normal, and any other to
upgrade.)

| Crash or halt point | Durable state left | Next start routes | Outcome |
|-------------|--------------------|-------------------|---------|
| First-run init, after the active-model write | Active model set, no row | Normal | Nothing else to do |
| Upgrade route, before the entry commits | No upgrade row; Topic start record may already be committed | Upgrade | Starts the message upgrade afresh; Topic reconciliation keeps a matching start record |
| After stage 0's progress reset, before the entry | Row in progress, `done = 0`, no key, abandoned target | Resume | Fresh entry toward the configured model; the abandoned vectors are deleted as foreign |
| Entry, between its first row write and the rewrite (the second snapshot changed `done` or `total`) | Row with the new target, the first snapshot's `done` and `total`, and on a keyed resume the saved key | Resume | The entry snapshots and counts again, with the gate already up, and the row takes that `done` and `total` |
| After the entry, before foreign deletion | Row with the new target | Resume | Stage 0 finds the same foreign vectors; stage 1b deletes them |
| Inside a batch's transaction | Batch rolled back; `done` and key as the last committed batch saved them | Resume | Resumes after the saved key and re-embeds from there |
| After a batch committed, before its progress write | Batch written; `done` and key of the batch before it | Resume | Resumes after the saved key, redoing that one batch idempotently |
| Embed backend failure in the re-embed (`HaltError`) | `done` and key as saved | Resume | Resumes after the saved key; this process exits non-zero |
| Re-embed complete, before the coverage check | `done = total`, key at the pass's last entry | Resume | Resumes after the saved key: nothing to re-embed but entries created since the previous entry; runs the coverage check; flips |
| During the coverage check, by crash or `HaltError` | Row as the re-embed left it; the check's committed batches written | Resume | As after a completed re-embed; the check re-embeds only what is still missing. A halt also exits this process non-zero |
| Coverage check complete, before the flip commits | Row as the re-embed left it; every surviving entry of the pass has a `NewModelID` vector | Resume | As after a completed re-embed; the check finds nothing missing unless an item was edited since; flips |
| After the flip commits, before superseded deletion | New active model, no row, old message vectors; matching Topic record in `topic_reembed` | Normal | Orphan cleanup deletes the old message vectors; Topic reconciliation retains the phase |
| Nothing to flip, after the clear commits | No upgrade row; matching Topic record in `topic_reembed` | Normal | Orphan cleanup; Topic reconciliation retains the phase |
| Cancel, before the clear commits | Row still set | Cancel | Cancels again |
| Cancel, after the clear, before or during vector deletion | No row, non-active vectors | Normal | Orphan cleanup deletes them |

The gate state (the row) and the active model change only in committed
real-table transactions, so no crash leaves them out of step with each
other. Every vector step either writes keys it can rewrite or deletes by
model ID, so redoing one is harmless.

Where a resume lands: every row above that resumes continues after the saved
key, at the first entry the pass has not reached, whatever was deleted
below the key or created since (§4). Its `done` is recounted at entry, so it
can be lower than the value saved before the crash. A row with `done = 0` (no batch
had committed) has no key and starts fresh from the first entry. A row with
progress and no key resumes by position instead, and the coverage check
re-embeds whatever that seek skipped. Either way the check runs before the
flip, so every surviving entry of the pass has a `NewModelID` vector when the
flip commits, apart from the gaps listed under
[The coverage check](#the-coverage-check).

---

## 8. Invariants

An engineer changing routing, serve's handling of a route, the engine, the
ordinary vector writes or the embed and chunk workers must preserve these:

1. **Only first-run initialization and the flip set the active model.** No
   worker, write path or other step sets it.
2. **The flip is one real-table transaction.** It sets the active model and
   deletes the `upgrade_state` row and conditionally starts the Topic phase
   together, and never reads or writes vec0.
   Vector deletion is a separate, idempotent step after it commits.
3. **Vectors are written before progress is saved.** `done` and the resume
   key advance only after the batch's vector transaction committed, so
   neither covers an entry whose batch did not commit. Each entry they cover
   was written by that commit, or skipped by it as edited or deleted.
4. **The resume key is saved with its target, after its batch.**
   `SetInProgressAt` writes `done`, `total`, the key and `target_model` in
   one statement, only once the batch the key covers has committed its
   vectors. Every other write of the row leaves no key. A resume with a key
   continues after it and never seeks by position.
5. **Every surviving entry of the pass has a `NewModelID` vector before the
   flip.** The coverage check runs after the re-embed and before the flip
   whenever `OldModelID` and `NewModelID` differ, and writes vectors only,
   never progress. Its known gaps are listed in §4.
6. **Upgrade vector writes are idempotent and never under the active
   model.** A batch rewrites its rows by full row key; the store refuses an
   upgrade write under the active model.
7. **An upgrade vector lands only for an entry that still holds the text it
   was embedded from.** Inside the batch's write transaction, after the
   active-model check, an entry whose row is gone or whose text differs from
   the embedded text is skipped, so the write never adds a `NewModelID`
   vector of an old text or of a deleted entry. This holds for the re-embed
   loop and the coverage check alike, since both write through
   `WriteUpgradeEmbeddings`.
8. **Nothing is written or deleted before `Run`'s active-model check.** The
   recorded active model must exist and equal `OldModelID` before stage 0
   lists foreign vectors.
9. **The target is recorded with the entry.** `SetInProgressFor`, or
   `SetInProgressAt` on a resume with a key, writes `in_progress` and
   `target_model` in one statement; progress ticks write the same target.
   Saved progress is reused only toward the same target (or a row with none
   recorded, judged by its vectors).
10. **Abandoned progress is reset before abandoned vectors are deleted**, and
    foreign vectors are deleted only after the entry has committed, with the
    gate up.
11. **Cancel clears the row before deleting vectors.** A failure before the
    clear commits is fatal; one after it is logged.
12. **Nothing to flip never runs the superseded deletion.**
13. **The `upgrade_state` row is the only upgrade gate.** It is durable and
    read by every process. Routing, the ordinary vector writes and the
    workers' check before a claim treat an unreadable row as an error; only
    the availability probes read one as no upgrade.
14. **`DecideStartup` decides and does not act**, apart from first-run
    initialization.
15. **The schema has one home.** The `upgrade_state` DDL and identifiers,
    the resume key columns included, live only in `upgrade_schema.go`; every
    writer runs `EnsureUpgradeStateSchema` inside its own write transaction,
    which adds every missing column; the reader never migrates and reads a
    table that lacks any of the later columns.
16. **The engine and orphan cleanup do not recover panics.** A panic there is
    a process-level fault (see
    [Error handling](engineering-best-practices.md#error-handling)); the
    durable state above makes the next start safe.
17. **No ordinary vector write lands while an upgrade is in progress.**
    `WriteEmbedding` and `WriteChunk` read the row in their own write
    transaction and refuse; during the window only `WriteUpgradeEmbeddings`
    (the re-embed and the coverage check) writes vectors.
18. **The pass's caps come from a snapshot taken with the gate up**, so
    every row that can hold an old-model vector is inside the pass, and so
    inside the coverage check.
19. **The embed and chunk workers never cache the active model.** They read
    the row, then the active model, before each claim, and a write refused
    only because an upgrade entered or a flip committed is not a failure.
    No restart is needed after a flip.
21. **An ordinary vector lands only for current text, and the gates come
    first.** Inside the write transaction, after the upgrade and
    active-model checks, `WriteEmbedding` skips an item that is gone or
    holds another text than the embedded one, and `WriteChunk` skips the
    whole chunk when any constituent does, so no ordinary write adds an
    orphan vector or a vector of an old text under the active model.
    `WriteChunk`'s thread grouping checks (metadata and generation)
    also come after the gates.

---

## 9. How it is verified

- Routing: `internal/startup/modelcheck_test.go`.
- Indeterminate probes, resolver/config error priority, reachable-backend
  refusals and no-embedder normal/first-run/cancel versus upgrade/resume:
  `cmd/recall/serve_startup_failure_test.go`; running-binary Topic operation
  coverage and no Topic reconciliation: `test/acceptance/topics_embedding_test.go`.
- Serve's cancel route and its log line: `cmd/recall/serve_cancel_upgrade_test.go`.
- The engine, entry, enumerator, re-embed, coverage check and flip,
  including the precondition, the keyed resume after deletes and edits below
  the saved progress, a row with no key, rows committed just before the
  gate, third-model handling, nothing to flip and cancel:
  `internal/upgrade/*_test.go`.
- Topic model reconciliation, resume and superseding paths, and state-only
  writes: `internal/worker/topic_embed_test.go`; immediate runtime startup
  ordering: `internal/serve/runtime_topic_model_test.go`. The flip's matching
  and nonmatching Topic records, and failures after its Topic update in both
  flip branches, are covered in `internal/upgrade/flip_test.go`.
- Real-HTTP startup across Topic counts and owner schemas, plus steady
  restart and model/data preservation: `cmd/recall/serve_startup_scale_test.go`.
  See the [test writing guide](../guides/test-writing-guide.md#startup-schema-scaling)
  for the comparative timing contract and opt-in diagnostics.
- An entry edited or deleted between its read and its batch's write:
  `internal/store/vec_test.go` and the re-embed, coverage and engine tests
  in `internal/upgrade/`.
- The row's schema, migration, writers and readers, including the
  in-transaction read: `internal/availability/upgrade_state_test.go`.
- `EmbeddingIDsByModel`: `internal/store/vec_test.go`.
- The store's refusal of ordinary vector writes during an upgrade:
  `internal/store/upgrade_gate_test.go`.
- An item edited or deleted, or a thread re-keyed or regrouped, between
  a worker's read and its ordinary vector write, and the gates winning
  over the skip: `internal/store/write_text_check_test.go` and
  `internal/worker/text_race_test.go`; the thread grouping generation
  itself: `internal/store/thread_keys_test.go`.
- The embed and chunk workers through the window (holding, a refusal
  mid-attempt, and an upgrade run with the workers draining through it):
  `internal/worker/upgrade_window_test.go`.
- End to end in a resident process (routing, resume, atomic flip, re-embed
  correctness and the window's refusals):
  `test/acceptance/upgrade_*_test.go` and
  `test/acceptance/status_upgrade_in_progress_test.go`.
