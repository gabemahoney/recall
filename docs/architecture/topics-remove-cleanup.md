# Topics: remove, delete and clean-up

Part of the [Topics design](topics.md), which indexes every section. Remove and delete, deferred physical work, and serve's clean-up and expired-lease sweep.

## 19. Remove, delete and deferred physical work

remove and delete take values out of one of the acting owner's live Topics and
delete a Topic. The caller contract (parameters, results, refusal texts) is in
[topic-writes.md](../reference/topic-writes.md) ([`recall topic remove`](../reference/topic-writes.md#recall-topic-remove),
[`recall topic delete`](../reference/topic-writes.md#recall-topic-delete)), and the
bindings are §7 and §8. The code
is `internal/core/topics_remove.go` and, in `internal/store`, `topic_remove.go`
(each write kind's visible commit), `topic_purge.go` (the row count and the one
row-deletion function) and `topic_embedstate.go` (the read of the current Topic
model and the model list); each file's header states its part at code level.

These commits and publishes maintain the
[awaiting-purge count](topics-storage.md#the-awaiting-purge-count) alongside their visible changes.

### What the caller sees at once

A visible commit changes what callers see before it returns, whatever became of
the rows:

- **A removed value** is marked removed, or has its rows deleted, by the commit.
  The mark is `removed = 1` with `removed_by` cleared (no removing stage), and a
  mark of a visible commit is in force at once (§11), so every read, lookup,
  count and check stops seeing the value in that commit.
- **A deleted Topic** is recorded in state `deleted` and its key rows and key
  document are deleted, so none of its keys addresses anything. Every value
  stored under it is not live (§11), whatever its own marks.
- **Usage** falls by exactly the values, value bytes and key bytes freed, in the
  same commit (§11).
- **Re-creation.** A key a delete freed can be created again by an add. That is
  a new Topic, never the deleted one revived: it holds none of the old values,
  and its display key is the written form of its first add (§12).

Results never depend on whether rows were deleted or left behind: the same
state results and usage come back either way.

### Remove

Remove matches each value by exact bytes among the Topic's live values, through
the by-bytes lookup (§14): the hash narrows to candidates, the bytes of every
candidate are compared in Go, and liveness is the shared definition. A byte that
differs, a repeat of a value after its first position and a value the Topic does
not hold are all not present, and a key that resolves to no live Topic finds
nothing. Neither remove nor delete ever creates a Topic, and the single-transaction
remove and delete create no owner record; only a staged remove's lease take does
([The staged remove](topics-staged-writes.md#the-staged-remove)).

- **The last value deletes the Topic.** When the values removed are every live
  value of the Topic, the commit deletes the Topic exactly as a delete does, so
  a Topic never stays live with no value.
- **Accepted input fits the marking budget.** The supplied-item limit is
  below the store's 1,000-distinct-value capacity, because marking costs one
  budgeted row (§13). When the by-bytes lookups or the liveness checks of
  their matches would pass the read bound, the commit rolls back having
  changed nothing and reports that it must stage, and core runs the
  remove staged on the owner's lease
  ([The staged remove](topics-staged-writes.md#the-staged-remove)) with identical
  results. A last-value remove also reads the stored values for the inline
  decision (below); if that read meets the bound it does not stage, but leaves
  the rows to clean-up, as delete does, and the Topic is still deleted. A staged
  remove that takes the Topic's last live value retires the Topic at its
  publish the same way, and a staged remove of every live value marks no value.
- **Both per-call limits apply.** Remove checks no size cap, Topic cap,
  value cap, storage cap or embedding bound, so an owner over every lowered cap
  can still remove and delete.

### Delete

Delete resolves any key of a live Topic and is always one transaction, whatever
the Topic holds. It never reads values to compute what it frees: the usage it
frees is the live value count and bytes the Topic record holds, plus the Topic's
key bytes. It never stages, so a read bound met by its one bounded read of the
stored values is not a refusal: the rows are left to clean-up and the Topic is
still deleted.

### Inline or deferred

Deleting a value's rows is physical work, and a visible commit does it inline
only when a short transaction can hold it; otherwise it deletes none and the
rows wait. A staged remove's publish is such a commit and decides by the same
three conditions, counting the values it matched. The values whose rows are in question are the matched values of a
remove, and every value stored under a deleted Topic, live or not (removed
values and the rows of abandoned stages not yet cleaned included).

**The count comes before the delete.** A value has a value row, a value-index
row and up to one vector per model: the current Topic model, when one is
recorded, and each model on the model list (§10). Which vectors exist is never
read; the count assumes every one may, so it is an upper bound read from the
embedding-state record alone. With no current or listed model the count is the
two rows per value. With a current model and none listed, every value counts as
one possible vector even when no vector exists: 64 values can be deleted inline,
and 65 leave every value, index and vector row to clean-up.
Each listed model adds one possible vector per value to that count, so the
inline limit permits proportionally fewer values with one or two models
listed. The [database review rule](engineering-best-practices.md#vec0-deletes)
defines the vector-table constraints.

**Three conditions, all of which must hold.**

- **At most 1,000 rows** (the row budget, §13), the value rows, index rows and
  vectors together. With no model recorded 500 values land exactly at the budget
  and delete inline, and 501 delete nothing.
- **At most 64 vectors** (`TopicInlineVectorLimit`). vec0 reads a vector before
  it deletes it, so vector deletes are the slow rows, and a visible commit also
  writes the rest of its change (counts, usage, the key rows of a deleted Topic)
  in the same transaction while the caller waits. The limit is below the 250
  vectors a transaction may delete at most (§13, `TopicVectorCap`), which only a
  transaction that does nothing else may approach.
- **Within the read bounds.** The stored values are found through the Topic's
  index entries, charged to the bound (§14). A set larger than the limits allow
  could never be inline, so the read stops one entry past the most that could
  be (501 with no model recorded) and decides without reading further.

A commit that is not inline deletes no value, index or vector row at all, never
a part of them.

**Marks versus deletion.** A remove whose values are not inline marks them
removed (a visible commit's mark, or at a staged remove's publish the stage's
marks, which that publish puts in force); one that is inline deletes their rows
and marks nothing. A staged remove's marks are written before its publish, so an
inline publish deletes rows that are already marked. Both lower
the Topic's counts and the owner's usage by exactly the values and bytes
removed, so the caller-visible result is the same. A delete or last-value remove
that is not inline leaves the rows stored under a Topic recorded deleted. The
value-index rows of a marked or left value stay until purged, which is the
exception for lexical statistics in §11.

**Where rows wait.** Rows a visible commit does not delete are not live, and no
read, lookup or count sees them. They wait for the Topic clean-up (§20), which deletes
them in spaced batches; until it has, they can still count toward a later
by-bytes bucket's read bound
([When an add is staged](topics-staged-writes.md#when-an-add-is-staged)).

### The purge primitive

One function deletes the rows of a set of one owner's value numbers, whoever
calls it (a visible commit or a clean-up batch). It also owns the
[awaiting-purge lowering](topics-storage.md#the-awaiting-purge-count), so every deletion path
keeps the count exact without a second copy of deletion:

- the value rows by one set statement and the value-index rows by one set
  statement, whatever the number of values; one statement per table, never one
  per row, and the numbers travel as one JSON array argument, so no number of SQL
  variables bounds a batch;
- each value's current-model vector and every listed-model vector by one
  prepared point delete on its derived key, built from the value number and
  the model. Inline deletes and clean-up use this same primitive.

**Vectors are deleted only by primary key.** vec0 answers a delete by a set of
keys or by a partition filter with a scan of the whole vector table, whatever the
set's size, so no such delete exists in the store. A point delete carries no
owner predicate: the value numbers are the owner's because the caller read them
under the owner, and the keys are derived from them. Every statement is in the
transaction record (§13) with its table class, kind and rows, so the tests prove
the limits from the record.

**Merge-batch set-statement exception.** A batch
performing physical merge work may use one set UPDATE plus one set DELETE per
value or value-index table. The original rule's purpose is to prevent per-row
statements; the set pair preserves that purpose while allowing live rows to
move and final non-live rows to be purged in the same bounded batch. Numbers
still travel as one JSON array per set statement, never as per-row statements,
and vectors still use only the derived-key point deletes above.

The transaction checker admits exactly this pair only when the record is a
batch, `MergeWork` is true, and its kind is `merge_completion`, `cleanup_batch`
or `publish`. A kind alone grants no exemption: ordinary cleanup and publish
records have no merge-work marker. Two UPDATEs, two DELETEs, larger combinations
and an UPDATE/DELETE pair in any unrelated batch remain invalid. The 1,000-row
budget, 250-vector cap, 64-vector inline limit, read bounds and 150 ms batch
spacing are unchanged. The shared source-and-probe read bound (§23) enforces
the ordinary batch rules; it is not a further exception.

### Who deletes a Topic

The Topic deletion step is one function shared by delete and a last-value remove:
it records the state `deleted`, deletes the key
rows and the key document through the key helpers of §22 and frees the owner's usage, reading no value. A
Topic is never deleted automatically: only an explicit delete, a remove of its
last value or the abandonment of the stage that created it (§9) records one
deleted.

## 20. Clean-up and the expired-lease sweep

Clean-up is the physical work that never changes what a caller sees: it
reclaims the rows and records the visible commits and the abandoned stages leave
behind ([Inline or deferred](#inline-or-deferred); §9), and the space of replaced vectors. It
runs in `recall serve` only, in the one
Topic worker (`internal/worker/topic_cleanup.go`) whose other job is the
expired-lease sweep. Row batches are in `internal/store/topic_purge.go`,
vector-space batches in `internal/store/topic_vecspace.go` and the
sweep in `internal/store/topic_lease.go`; each file's header states its part at
code level.

Physical deletions use the shared
[awaiting-purge lowering](topics-storage.md#the-awaiting-purge-count); mark clearing never changes it.

### The kinds

Row discovery reports the first kind with work, in this order, so each kind
makes the next possible:

1. **Complete moves** (`complete_moves`) re-stores eligible live values at their
   reserved positions and purges final non-live rows through the shared
   `RunTopicMergeBatch`, with the clean-up transaction kind. The placement and
   mark-preservation invariant is in [§23](topics-keys-merge.md#one-level-deep). Moves precede purge,
   so a move normally purges its own collapsed rows.
2. **Purge** deletes the rows of values that are not live (§11): removed by a
   visible commit or a published remove stage, stored under a deleted Topic, or
   staged by an abandoned stage, or finally collapsed by a merge. The general
   merged-source branch checks the owner-scoped target before reading source
   values and excludes sources whose target is live. Their final non-live rows
   are found through the sparse mark and finished-stage branches. The shared
   purge rule rejects live merged-in rows and every row carrying an in-flight
   stage's reference or mark.
   It uses the one row-deletion function
   ([The purge primitive](#the-purge-primitive)), so a purge batch deletes the value, index and vector rows
   exactly as an inline commit does.
3. **Abandoned removes' marks** are cleared (`removed` and `removed_by`): the
   values were live all along and stay live.
4. **Abandoned merges' collapse marks** (`clear_merge_marks`) are cleared
   (`collapsed` and `collapsed_by`): they already have no effect on liveness.
5. **A published add's stage references** (`staged_by`) are cleared, which
   liveness already reads as no stage.
6. **Finished stages** (published or abandoned), including merge stages, are
   deleted when no value reference, mark or lease refers to them (`delete_stages`).
7. **Deleted Topics** that no value, stage, merge or key references are deleted.
8. **Empty merged-away Topics** (`delete_merged_topics`) are deleted once no
   value is stored under them and no stage, merge or key references them. A
   move batch also retires its emptied source when these reference checks pass.

Never touched: a staging stage or any value carrying its stage reference or
mark, including a live value. A lease reference protects its stage and the
values referring to that stage even if the stage is anomalously finished;
clean-up leaves them for the holder or expired-lease sweep to resolve. Owner
records and their indexes are also untouched. Vector-space discovery separately
finds **chunk deletions** (`chunk_deletion`) before **compaction batches**
(`compaction_batch`), as [Vector space](#vector-space) describes. The loop
alternates row and vector-space attempts when both have work.

### Batches

Row discovery is one read snapshot across owners, outside any write
transaction. It finds the first kind with work and one owner it is outstanding for.
`FindTopicCleanupForOwner` shares this discovery restricted to one owner,
resolved by the owner index in the same read-only snapshot; a missing owner is
never created. For moves, purge, mark clearing and stage-reference clearing,
discovery also returns a qualifying value as a progress seed. The batch runs as
one transaction of the clean-up kind under that owner and re-selects its rows
from the same statement parts. It rechecks the seed's current liveness and stage
protection like every candidate, so a candidate that stopped qualifying meanwhile
is not touched and a batch with nothing left changes nothing. Putting the seed
first lets successive discoveries make progress even when protected marks fill
more than a batch's read allowance.

Move, purge, mark-clearing and stage-reference-clearing transactions stream raw
candidates with `UNION ALL`, with the read limit before the safety verdict. Every
examined candidate charges the shared `TopicValueReadBound` (§14), including
protected rows and repeated appearances of the same value. Only the final set
of mutation numbers is deduplicated. The bounded stream stops when the read
allowance or mutation limits are reached; neither a whole-source scan nor
distinct accumulation precedes that limit. Mark and reference clearing use one
set UPDATE with one JSON-array argument; physical merge work follows the
qualified statement exception in [§19](#the-purge-primitive).

- **Within the limits.** A batch changes at most 1,000 budgeted rows (§13) and
  deletes at most 250 existing vectors (`TopicVectorCap`), by point deletes
  (§19). Purge and physical merge batches size their value population against
  the shared operating allowance of 32 possible vectors
  (`topicVectorDeleteBatchLimit`). Each value charges one possible vector per
  current or listed model, even when that vector is absent, plus its value and
  index rows. Batch sizing targets the operating allowance and row budget,
  admitting at least one value for progress; the transaction enforces the hard
  row and vector caps. The smaller operating allowance leaves headroom for
  vec0's read before each vector deletion and is independent of the
  visible-commit inline limit (§19). Purge also stops admitting candidates once
  62.5 ms of monotonic lock-hold time has elapsed
  (`topicPurgeReadHoldLimit`), after admitting at least one safe value. This
  reserves time for atomic set deletions, vector point deletes and commit;
  protected candidates still charge the read bound. Read bounds and
  eligibility can reduce a batch further. These operating guards cannot
  preempt a single database operation or guarantee the hard 250 ms hold limit.
  A stage-deleting batch deletes at most 1,000 records; a Topic-deleting batch
  deletes at most two Topic records.
- **Spaced.** Each batch is a batch transaction (§15): one at a time across
  owners, at least 150 ms after the previous one ended, in any process.
- **Idempotent.** Run twice, or stopped by a crash at any point, a batch leaves
  the same state: a transaction that did not commit changed nothing, and the next
  discovery finds the rest. The worker keeps nothing between passes.
- **Never changing a read.** A move writes the placement already exposed to
  readers; other changes act only on rows that liveness already treats as not
  there, or on marks and references that have no effect, so no
  read, count, usage figure or check returns anything different before and
  after, with the one exception in §11: the value-index statistics count rows
  awaiting purge, so lexical search scores can shift as purge deletes them. Only
  the cost of a read otherwise changes: the by-bytes read bound
  ([When an add is staged](topics-staged-writes.md#when-an-add-is-staged)) and the status read (§18) get cheaper as rows go.
- **Stage and lease protection is rechecked.** All value-changing kinds apply
  the protection above inside the write transaction, including when the
  discovery handle is stale. Move batches never change a stage or lease.

### Vector space

The Topic vector table is vec0 with a TEXT primary key (`vector_key`), owner
and model partition keys, and 1,024 four-byte numbers per vector. A chunk is
1,024 vector slots in one partition, with a 4 MiB vectors blob. sqlite-vec
v0.1.6 frees no chunk, reuses a deleted slot only in the partition's newest
chunk and reads the whole vectors blob of every chunk on every KNN, before
applying validity or an IN-set. Without clean-up, churn therefore grows both
disk use and KNN cost even when the number of live vectors stays fixed.

The layout has exactly four shadow tables; no metadata or auxiliary columns
are declared. `topic_vectors_info` holds version keys. `topic_vectors_chunks`
has an AUTOINCREMENT primary key `chunk_id`, `size`, an unused `sequence_id`,
`partition00` and `partition01` for owner and model, a 128-byte `validity`
bitmap and the slots' internal `rowids`. `topic_vectors_rowids` maps each
vector's AUTOINCREMENT internal `rowid` to its key in `id`, its `chunk_id`
and its `chunk_offset`. `topic_vectors_vector_chunks00` holds a declared
`rowid` column containing the chunk id and the `vectors` blob. That column is
not an INTEGER PRIMARY KEY: SQL `rowid` names the declared column, while
`_rowid_` names the real row id that vec0's blob API opens.

A vec0 point delete clears the slot's validity bit and deletes its row-id
mapping; its old slot row id and vector bytes remain. An insert takes the
first free slot of the partition's highest-id chunk, or creates a chunk row
followed by a vector-blob row. The blob row's real row id equals the chunk id
because the two are allocated in step. Chunk ids use AUTOINCREMENT while
real blob row ids use the highest present id plus one. Deleting the table's
highest chunk would break that pairing on the next new chunk. Clean-up
therefore never deletes any partition's newest chunk, even if empty, which
keeps the table's highest id by construction; the transaction also guards
that highest id. An emptied owner or model partition retains exactly one
reusable 4 MiB chunk.

**Chunk deletion** removes one all-invalid older chunk per transaction,
deleting exactly its `topic_vectors_chunks` row by `chunk_id` and its
`topic_vectors_vector_chunks00` row by real `_rowid_`. Such a chunk has no
row-id mapping, so no dangling vector remains. The info table, row-id table,
`sqlite_sequence` entries and other chunks are untouched. These two deletes
are the only direct shadow-table writes outside vec0's own statements.
The chunks table is a declared shadow table, so ordinary SQL needs defensive
mode off; `store.Open` leaves it off on its connections.

**Compaction** runs only when partition slots exceed 1.5 × valid vectors +
1,024. It selects the nonempty older chunk with the fewest valid slots,
breaking ties by lowest chunk id, and rewrites at most
`TopicCompactionBatchLimit` (64) valid vectors per batch. Every move uses a
vec0 prepared point delete and insert under the same derived key, original
SQL-typed owner/model partition and exact vector bytes. The source blob is
read once, its valid slots' key mappings are read by indexed points and all
mappings are checked before writing; bytes are never decoded to floats.
No value rows, lexical indexes or value-row vector records change, so KNN
results and distances remain identical. The message `embeddings` table and all its shadow tables
are never accessed.

Empty older chunks are deleted before compaction. After each compaction
batch, discovery selects the partly emptied sparsest source again, or finds
it empty for a separate deletion before further compaction. A partition
over the threshold has a sparsest older chunk with at most 682 valid slots.
Older chunks were full when they stopped being newest and receive no
inserts, so emptying and deleting that source removes at least 342 invalid
older slots without adding any. Once older chunks have no invalid slots the
threshold cannot hold: compaction terminates. After clean-up, every partition
has at most 1.5 × valid vectors / 1,024 + 1 chunks.

`DiscoverTopicVectorSpace` reads chunk records across partitions in one
read-only snapshot, outside a write lock or owner lease, with no value or
vector-blob reads. It returns deletions first and a compaction candidate only
for a partition with no empty older chunk. Each batch re-reads its partition
in its own write transaction, rechecking eligibility and selecting the actual
sparsest source there. The per-partition chunk scan is the approved read of
vec0's unindexed layout; blob and row-id lookups are indexed points. A stale
candidate returns `TopicVectorSpaceNoLongerQualifies`, successfully rolling
back even spacing bookkeeping, so concurrent removals and replacements
cannot be resurrected or reverted.

Both kinds commit independently under the shared 150 ms spacing, 1,000-row
budget, 250-vector cap and 250 ms hold limit. A deletion charges its two
shadow rows to the row budget; compaction's 64-vector ceiling is independent
of the visible-commit inline limit. Reading the source blob once avoids
repeated point blob reads, and the smaller compaction ceiling leaves hold
margin for late-slot moves. Both the upgrade hold and pause seam apply.
The [loop](#the-loop) rediscovers idle work at least every 10 seconds and
rechecks stop and both holds before each batch, including a later candidate
after a stale one. A restart needs no saved source, key or cursor.

Freed pages go to SQLite's freelist (`auto_vacuum` is off), where later writes
anywhere in the database reuse them; the file does not shrink without VACUUM.
This reuse is what Topic space reclamation provides.

`TestTopicVectorSpaceLayout_*` in `internal/store/vec_test.go` pins this
layout and these primitives through `store.Open` on the shipped SQLite 3.47.0
WASM bundle (`internal/sqlitewasm`), ncruces/go-sqlite3 v0.20.0 and sqlite-vec
v0.1.6; a native substitute does not verify that runtime. A pin failure
requires reworking these primitives and the backup advice before a dependency
change. An SQL dump and restore can renumber real blob row ids after chunk id
gaps; the [operator backup rule](../operator/setup.md#backup-rule) preserves
the pairing.

### The loop

With semantic search on (including when the key is absent), the loop and
its first expired-lease sweep start after Topic model reconciliation
succeeds, or is skipped because no embedder resolved
([The current Topic model](topics-storage.md#the-current-topic-model)).
For off startup, see [Where it starts and stops](#where-it-starts-and-stops).

The worker rechecks stop, pause and upgrade holds after discovery, before
starting any kind of batch. `Step` makes at most one batch's progress. Row
and vector-space attempts alternate when both have work, starting with rows;
failed or unchanged batch attempts also yield their next turn. If the first
class has no work or makes no progress, the step tries the other class.
Continuous row work cannot starve vectors, or vice versa. Candidates are
always rediscovered from committed state; only the next class to try is kept.

The loop runs the next step after a progressing batch and otherwise polls
every 2 seconds by default. Idle waits are capped by the named
`TopicCleanupVectorPollInterval` (10 seconds), even with a longer configured
poll, so idle partition discovery runs at least that often. Sweep deadlines
and the pause seam's shorter poll can wake it sooner. It checks the sweep's
due time between batches, so a long drain cannot starve the sweep.
A failed batch is logged with fixed kind text
(`topic clean-up: <kind> batch failed, retrying`), and retried on a later pass.
Vector invariant failures use the distinct `batch invariant guard failed,
retrying` category; discovery failures have fixed `vector-space discovery`
text and also distinguish the invariant guard. Repeated failures of the same
operation/category are suppressed until success; a changed kind or category
is observable. Logs contain no owner, model, key, value, cursor or raw error
text, and cancellation logs no failure. The worker has no `recover`: a bug
crashes the process, as every background worker does (engineering-best-practices.md, Error
handling).

### The upgrade hold

No clean-up batch runs while a message upgrade runs: the upgrade engine
rewrites message state in the same store and should not compete with
clean-up for the write lock. With semantic search on,
`Runtime.StartTopicBackground` sets the hold from the routing decision
(an upgrade or a resume of one, and no other), so it
is set before the engine begins, and serve calls `ReleaseTopicUpgradeHold`
when the engine returns successfully. After an engine failure serve shuts down
and the hold stays. The hold pauses batches only; the sweep keeps running.
Topic results and usage are unaffected.

A test seam holds the batches too
([Test seams](../operator/serve.md#test-seams)): while it is unset nothing pauses.
While it is set and its file is missing, batches hold, and they run once the
file exists. The sweep ignores it.

### The expired-lease sweep

A write that finds an expired lease resolves it as described in
[The owner lease](topics-staged-writes.md#the-owner-lease) (Abandonment), but an owner that never writes again would keep a dead stage
forever. The sweep is serve's answer: it runs once at start and then every third
of the lease period, across owners (a permitted cross-owner read), and is never
held by the upgrade or the test seam.

It finds the owners whose lease the expiry rule ([The clock](topics-staged-writes.md#the-clock)) judges expired,
in a read snapshot, and abandons each in its own spaced transaction that reads
the lease again first: a lease renewed or taken afresh since the snapshot is
left alone. The effect is the one abandonment always has: the stage recorded
abandoned, an abandoned add's created Topic recorded deleted with its key rows
deleted, the lease cleared. The stage's rows and marks stay, without effect, for
clean-up. A failure on one owner does not stop the others.

### Where it starts and stops

`serve.Runtime.StartTopicBackground(ctx, decision, log)` starts the worker.
Serve calls it once, in `cmd/recall/serve.go`, after the connectors start.
With semantic search on, routing has already finished its work (a cancelled
upgrade's row cleared, the normal route's orphan cleanup run). Off startup
follows [Semantic search switch](semantic-search.md#semantic-search-switch).
The worker runs in every serve, with or without an embedder, because it needs
only the store. `OpenRuntime` never starts Topic background work; while on,
it runs before routing, when the upgrade hold is not yet known.

The worker is a runtime worker started with serve's run context. On shutdown serve
cancels that context, which ends an in-flight transaction (rolled back), waits
for the upgrade engine, and closes the runtime, which stops its workers
before the store closes (ingester-serve.md, Serve posture).

The one-shot CLI runs neither the sweep nor clean-up. It completes physical
merge moves only within a merge call (§23). Other deferred work waits for a
serve, without affecting visible values or usage; its retained rows can cost
reads (§18) and affect lexical statistics (§11).
