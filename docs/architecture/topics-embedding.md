# Topics: background embedding

Part of the [Topics design](topics.md), which indexes every section. The background embedding part of
[§10, Storage and isolation](topics-storage.md#10-storage-and-isolation): the Topic re-embed phase, the vector passes, the embedding store APIs and the Topic embed worker.

Retry and phase-check timings below are production defaults; tests may
explicitly shorten them through the [timing seams](../operator/serve.md#test-seams).

## The Topic re-embed phase

The Topic embed worker selects ordinary Topic work first and backlog only
when that selection is empty. Backlog selection runs only in `topic_reembed`.
It takes nonfailed members without a current-model vector first, in
model-index order: model (NULL first), first-outcome phase number,
then value number. This is not global value-number order. Due failed members
follow, earliest retry due first, with value number breaking ties. A bounded
heap produces this order from the owner ranges described in §14; each owner
stops after enough eligible nonfailed candidates for the requested limit.
Current-model successes leave those ranges immediately. Retry eligibility
uses the store clock.

Backlog batches use the new current model and the effective Topic's current
keys, with the [conditional outcome rules](#background-embedding-store-apis)
below. They keep the worker's input and byte limits and use
[gate rule 5](topics-embedder-gate.md#admission-rules), including every single-input call split from
a refused or malformed batch. A batch never mixes Topic work and backlog.
While a backlog batch waits, a visible-write wake or the at-most-one-second
poll withdraws it when Topic work appears. Fresh checks before enqueue and
after admission verify Topic priority, current model, phase and phase number.
An unadmitted withdrawal leaves no gate record; if admission wins the race,
the stale acquired handle is completed without embedding. Earlier completed
split outcomes may still commit conditionally; shutdown drops them. After a
running backlog batch completes, waiting message batches receive the next
admission.

A nonfailed member with a current-model vector at older keys is ordinary
Topic work in the [key-change tier](#background-embedding-store-apis), ahead of
backlog batches. A failed re-embedding makes it a failed backlog member; its
latest attempt records the current phase number, so that failure does not hold
the phase open. Awaiting key changes already have a current-model vector and
do not block phase completion. The [status counting rule](topics-reads.md#the-count-and-subtract-method)
explains their place in phase progress.

**Failures around an upgrade.** A member failed when the upgrade starts
waits through the message upgrade, then retries with the new model at backlog
rank. A member that fails during the Topic phase stays at backlog rank and
retries only when due. These values never take an ordinary Topic work slot,
so they do not lengthen the message-search outage. Values newly added or
pending at upgrade start remain ordinary Topic work, including their failed
retries. Each applied attempt records `latest_attempt_phase`
([Outcome records and durable retries](#background-embedding-store-apis)).

**The end condition.** Over live values, both must hold:

- Every backlog member has a current-model vector or is failed: no value
  remains in the nonfailed backlog state.
- Every failed value's latest attempt is in the current phase number,
  including failed nonmembers and retries that are not yet due.

The phase behavior and completion conditions impose no phase-drain deadline.
The release test's
phase-drain budget ([test-writing-topics.md, Release Topic tests](../guides/test-writing-topics.md#release-topic-tests)) is independent of
the foreground freshness targets.

A value failed at phase start therefore holds the phase open until attempted
in that phase. Failing again does not hold it open, even before its next
retry. A removed value or a deleted Topic needs no attempt. Within one phase
the condition only moves toward true: membership comes from the fixed
upgrade start, new values do not join it, a current-model vector is only
replaced, and latest-attempt numbers never decrease. Removal eliminates
blockers. This makes a successful snapshot check sound after its snapshot
closes, provided a superseding phase cannot use its result.

`TopicEmbed.Check` calls `Store.CheckTopicReembedPhase` in one read snapshot
outside any write transaction. The result records `InPhase`, `PhaseNumber`
and `Holds`; §14 specifies its exact per-owner read accounting. Only a true
result is followed by `Store.EndTopicReembedPhase`, which updates the singleton
to `steady` only while both `topic_reembed` and the checked phase number still
match. It is one `phase_end` background batch under the normal 150 ms spacing,
not a visible commit. Apart from normal spacing bookkeeping it changes only
the phase: phase number, upgrade start number, current model, model list,
stale-vector note and both pass positions remain intact. It takes no owner
lease and writes no value, lexical-index or vector row. From that commit,
still-failed values return to ordinary Topic work, ranked last and retried
when due.

`TopicEmbed.Start` schedules the check every 10 seconds
(`TopicReembedCheckInterval`) on the worker clock in an independent, joined
goroutine. Gate waits, blocked embeds or probes, and embedder unavailability
do not postpone it; a check never embeds or probes. Shutdown cancels and joins
it before the store closes. Neither processing nor checking starts without a
resolved embedder, so such a serve preserves the phase.

A restart with an embedder resumes the durable remainder without a new phase
number. A new upgrade, or resume for a different incoming model, supersedes
the phase and derives its backlog anew, including values completed for the
intervening model. No backlog runs during that message upgrade or after the
phase becomes steady. The [reconciliation table](topics-storage.md#the-current-topic-model)
defines these starts and the abandoned-upgrade path.

## Vector-pass store APIs

`Store.RunTopicVectorDeletionBatch` and `Store.RunTopicStaleVectorBatch` in
`internal/store/topic_passes.go` provide individual durable batches.
`worker.TopicPasses` runs them one at a time as the Topic counterpart of
`upgrade.OrphanCleanup`. `Runtime.StartTopicBackground` starts it in every
serve, with or without an embedder, after clean-up starts. With semantic
search on (including when the key is absent), reconciliation precedes both
workers and optional Topic embedding follows. Off startup is described in
[Semantic search switch](semantic-search.md#semantic-search-switch).
Neither `OpenRuntime` nor a one-shot CLI call starts the passes. They touch
only Topic vectors, value-row vector records and the embedding singleton,
never message data.

Each round selects eligible work from one singleton read snapshot, released
before batch work. The runtime's message-upgrade hold prevents both passes
and is rechecked after selection; each store batch independently rechecks
its durable phase and list or note under the write lock. When both qualify,
rounds alternate, including after an error. Committed work continues
immediately, even when a partial row completes no rows; the store owns
spacing. Idle, held and failed rounds wait the worker-clock interval
`DefaultTopicPassIdleInterval` (2 seconds). Subject to the hold and store
contention, deletion is discovered within one interval of the phase's steady
commit. `Start` launches one loop; `Stop` cancels its waits and store work
and joins it within the caller's stop context. Runtime close stops optional
Topic embedding, passes, then clean-up, before closing the store.

Each batch reads the embedding state and at most 64 value rows,
live or not and across owners, in value-number order through the primary-key
range after its progress. Every selected row counts against the ordinary
1,000-value read bound (§14); the background read-only checks exception does
not apply. Prefetch stops earlier once possible deletions reach the shared
32-vector operating allowance (`topicVectorDeleteBatchLimit`), admitting one
oversized row for partial processing. Stale-pass rows recording the current
model need no deletion and can use the full read allowance. The retained row
slice closes the cursor before vector mutation. A monotonic elapsed-work guard
at 125 ms (`topicPassWorkHoldLimit`) stops further work after progress,
reserving headroom for record/progress updates and commit. Prefetched rows
left unfinished or unprocessed are read again in a later batch; raw read
counts therefore need not equal distinct rows covered.
Each active batch uses its own transaction kind (`vector_deletion_pass_batch`
or `stale_pass_batch`), the row budget (§13), point deletes of derived keys
and the 150 ms spacing (§15). Operating allowances are backstops: they cannot
preempt model-list parsing or a single database operation, and do not establish
compliance with the hard 250 ms hold limit under release load.

**The deletion pass.** A deletion batch acts only in `steady` with a nonempty
model list, after the Topic phase's steady commit. It rejects a listed current
model before mutation, so no current-model vector, recorded or unrecorded,
can be deleted. Clearing first outcomes during either upgrade phase would
change derived backlog membership, which is why this pass is steady-only.
For each selected row it deletes listed-model vectors and clears the record
only when that record's derived key is among the keys deleted in this batch.
One value-table set UPDATE, with one JSON array of value numbers, clears the
model and key version together. It also clears a nonfailed value's
first-outcome phase number; a failed value retains its first outcome.

**Partial-row obsolete-vector deletion.** The model
list has no size bound. Across 252 models, one value can retain 251 obsolete
vectors alongside its current vector. Whole-row admission cannot
make progress on that value within the unchanged 250-vector cap. The deletion
pass therefore sorts derived keys in binary order and admits a prefix within
the remaining 32-vector operating allowance and elapsed-work guard. Large key
lists use one indexed range read of existing requested keys from vec0's pinned
row-id mapping, retaining at most the remaining allowance plus one existing
key to prove the row is unfinished. Membership filtering preserves unlisted
vectors within that range, including the current model. Absent keys require
no per-model probe sequence and count zero actual deletions. Small lists go
directly to bounded point deletes. The guard permits at least one actual
deletion, or completion of an entirely absent prefix, so it cannot strand a
row on absent keys. This narrow exception permits one value's
obsolete vectors to span batches; it preserves every read, row, vector,
inline and spacing limit, and the one-set-statement, one-JSON-array and
point-delete rules. The 251 obsolete vectors require multiple data batches,
each removing at most 32; the elapsed-work guard can make a batch smaller.
Final state completion is a separate empty batch.

A partial batch atomically clears an obsolete vector's record in the batch
that deletes its key, including when the row remains unfinished. If the
recorded obsolete key lies beyond the admitted prefix, its vector and record
both remain until that key's deleting batch. Progress stays at the last
**fully completed** row, or NULL if none has completed. The batch stops before
any later row, and continuation or restart selects the unfinished row first.
Already deleted keys are absent and count zero on retry, so there is no
double counting or vector left behind advanced progress. Current-model
vectors and every read-visible value remain intact at every commit: the row
stays live and read-correct, with unchanged placement, indexes, keys, usage
and awaiting-purge count.

**The stale-vector pass.** A stale batch acts with the note set in `steady` or
`topic_reembed`, never during `message_upgrade`. It reads each row's recorded
model and deletes the current model's derived key only when the row does not
record that model. The read and delete share the write lock, so a recorded
current vector cannot be lost to a concurrent embed write. This pass writes
no value row and changes no backlog membership.

**Pass progress.** Only pass batches advance their positions in the durable
embedding singleton; the worker holds no separate durable cursor.
Value numbers are never reused, and a value created after the list or note
was established cannot carry an earlier listed or noted vector. Increasing
value-number order therefore covers every required row. Model switches
discard progress through the [shared list-and-note rule](topics-storage.md#the-current-topic-model).
The final batch finds no row beyond its progress: deletion clears the list
and only its own position, preserving the note and stale position; stale
clears the note and both positions through the shared reset, preserving the
list. With awaiting-purge at zero, clearing the note allows the usual
[partition-only KNN form](topics-storage.md#vector-partitions-and-knn-forms).
The list clears only after a pass begun with that list has covered every
required row; the same rule applies to the note. A crash or restart resumes
the committed position unless a shared reset discarded it, revisiting an
unfinished row first. Vectors awaiting deletion never supply search ranks: reads use only
recorded current-model vectors (§25).

An inactive guard rolls back, including the durable spacing-end write.
Every active batch, including a partial or final empty batch, commits normal
spacing. `TopicPassBatch` returns counts and outcomes only: `RowsCovered`
counts completed rows, while `DidWork` is true even for a partial batch with
zero completed rows. `VectorsRemoved` counts actual deletions,
`RecordsCleared` counts cleared rows, and `Ended` identifies the final write.
No pass deletes value rows or changes the awaiting-purge count.

**Logs and failures.** The worker logs fixed `deletion` or `stale` kinds and
`started`, `ended` or `progress` classes with rows covered, vectors removed
and records cleared. The first successful active commit logs start and an
`Ended` commit logs end, including an empty pass; progress is logged at most
once per 10 seconds per active pass (`TopicPassLogInterval`). Counts cover
this worker's successful commits, restart with a new worker and may include rows revisited after a
durable reset; they are work counts, not durable coverage. Returned selection
and batch errors produce fixed `state_read_failed` (kind `state`) and
`batch_failed` classes once per failure streak and retry on later rounds
without advancing progress. Cancellation produces no failure line. Logs
contain no identifiers, positions or raw errors. The loop has no `recover`; a panic crashes the
process.

## Background embedding store APIs

`internal/store/topic_embedwork.go` supplies `SelectTopicEmbedWork`,
`SelectTopicEmbedBacklog`, `CheckTopicReembedPhase` and `WriteTopicEmbedOutcomes`,
with indexed selection ranges in `topic_embedselect.go`;
`topic_embedstate.go` supplies `EndTopicReembedPhase`. They are used by the
[Topic embed worker](#the-topic-embed-worker).
The store accepts already-classified outcomes; selection and durable writes
remain separate from network calls, classification and gate admission.

**States and selection.** States come from the value row, its effective Topic
and the current Topic model. Status and selection share the pending, failed,
awaiting-re-embedding and [derived-backlog](topics-storage.md#the-derived-backlog) predicates and the liveness rule
(§11). vec0 is never read to determine a state, a count or work selection;
nearest-neighbour search uses it separately (§25).

| State | Live value's recorded facts |
|---|---|
| Pending | No current-model vector, not failed and not a backlog member |
| Embedded | A current-model vector at the effective Topic's current key version, not failed |
| Awaiting re-embedding | A current-model vector at an older key version, not failed |
| Failed | The failed flag, with or without a current-model vector |
| Backlog | A backlog member without a current-model vector, not failed |

The ordinary selector takes these tiers in order:

1. Pending values, by increasing value number globally.
2. Awaiting re-embedding, by the effective Topic's latest key version, oldest
   first, then by effective position (§23). Changing a Topic again gives it a
   newer version and moves its awaiting work to the back of this tier.
3. Failed Topic-work values whose retry is due, by increasing due time with
   value number breaking ties.

Key-change work ranks below pending values to protect new-value freshness,
and above failed retries so a failing value never delays a working one. It is
suspended only during `message_upgrade`; outside that phase it includes
nonfailed current-model backlog members awaiting newer keys. Backlog-state
members and failed backlog members never take ordinary Topic-work slots:
the [phase's separate selector](#the-topic-re-embed-phase) processes them.
Values pending at upgrade start and newly added values remain eligible. A retry
is due at or before the store clock's current time; before that it is not
waiting work. No recorded current model means no candidates.

Each candidate carries its value number, owner, effective Topic, that Topic's
key version and keys in written key order, and the exact value bytes. An
outstanding merge resolves to the survivor's Topic, keys and version (§23).
The returned model and phase number, every owner's candidates and the selected
keys belong to one read snapshot. The owner-scoped traversal exception, bounded candidate
memory and read-only records are specified in §14.

**Conditional outcomes and replacement.** The write accepts a mixed batch of
successes, whole-input refusals and charged failures. In the write transaction
it rechecks three conditions for every outcome: the value is still live, its
effective Topic has the key version read at selection, and the current Topic
model is the model used. Any failed condition discards that outcome without a
row or vector change; subsequent selection uses the value's current state.
Stale refusals and charged failures are discarded exactly like stale vectors,
so a removed value or deleted Topic never reappears.

A success replaces the vector for that model by a prepared point delete of
the derived key followed by an insert, in the same transaction as the value
row's model, key version and outcome facts. The delete runs even when the row
records no vector of that model, replacing an unrecorded stale vector too.
A reader sees the old or new vector atomically, with exactly one after a
successful replacement. Failures leave all vectors intact: a failed value
with a recorded current-model vector stays searchable on it.

The whole batch uses one set UPDATE of the value table and point vector
deletes/inserts only. It runs as a spaced `worker_write` transaction under the
[row budget and vector cap](topics-bounds.md#13-the-row-budget) and
[batch-spacing rule](topics-bounds.md#15-batch-spacing). It checks every affected owner's
lease through the shared write retry, waiting with no transaction held.
Embedding, network calls and successful-vector serialization occur outside
this store write. Serialized vectors are reused across lease retries; every
attempt still rechecks the durable guards under the write lock. Within an
attempt, one prepared guard-read statement serves all outcomes and one
prepared vector-insert statement serves all accepted successes, avoiding
per-outcome SQL compilation.

The mixed transaction only reads leases. Finding an expired lease rolls back
the entire attempt before any outcome or vector changes. A separate spaced
`expired_lease_sweep` transaction re-reads that owner's lease under the write
lock and abandons it only if still expired. Each such transaction resolves
one owner: it can abandon one stage, clear one lease and delete the keys of
at most one still-staged add Topic while recording that Topic deleted. It
changes no value, value-index or vector rows. This keeps cleanup within the
two-Topic/key-set bound even when a batch spans many expired owners.

After cleanup the entire mixed batch retries, rechecking the current model,
each value's liveness and effective Topic key version, and each affected
owner's lease under the write lock. A renewal, publish or replacement between
attempts is respected by the cleanup re-read; a newly held lease routes the
next attempt through the shared wait. A newly expired lease causes another
rollback and a separate one-owner cleanup. Only affected owners participate.
The final mixed commit applies all still-valid outcomes atomically, with no
stage, lease, Topic or key cleanup. Cleanup commits and rolled-back attempts
have their own transaction records; the returned transaction record describes
the final mixed attempt. Both cleanup and mixed writes keep the global batch
spacing and all write limits.

**Outcome records and durable retries.** A whole-input refusal fails the value
immediately without incrementing `charged_failures`. A charged failure
increments that consecutive count; three enter failed. Below three, a
nonfailed value retains its derived state and selection rank. Success clears
the failed flag, both failure counters and the retry due time. Unavailability
is not an attempt and has no store outcome. For a key-change re-embedding, the
first two charged failures leave the value awaiting at its existing tier;
only entry into failed moves it to the backoff ladder. Once failed, it counts
only as failed, never awaiting, and its previous vector remains searchable.

Every applied attempt records the write snapshot's phase number in
`latest_attempt_phase`, which never decreases. The first success or entry
into failed records `first_outcome_phase` only when it is NULL; a
subthreshold charged failure does not create a first outcome.
`failed_retries` is zero on entry into failed and increments on each further
failed retry, refused or charged. It determines delays of 1, 2, 4, 8, 16, 30,
30… minutes from the attempt's store-clock time. Both counters and the due
time are durable value-row facts, so reopening neither loses a failure nor
retries it early.

## The Topic embed worker

`internal/worker/topic_embed.go` runs one serial processing loop and an
independent [phase checker](#the-topic-re-embed-phase) per serve with semantic
search on and a resolved embedder. `Runtime.StartTopicBackground` starts them
after routing, synchronous model reconciliation and clean-up startup, using
the runtime's store, local embedder, shared gate and log sink.
`OpenRuntime` starts none of this work.
Shutdown cancels gate waits, embeds, probes and clock waits, joins both loops,
then unsubscribes its wake signal before the store closes. The one-shot CLI
never embeds values. On a degraded on start without a resolved embedder,
there is no embed worker: new values stay pending, reconciliation leaves the
state record untouched, semantic and hybrid searches refuse at tier 6, and
clean-up still runs.

The worker polls at intervals of at most one second. A same-process visible
Topic commit also wakes it immediately. `Store.SubscribeTopicWrites` supplies
independent capacity-one signals: notifications coalesce, contain no content,
and send without blocking the writer. They follow a successful visible commit,
including a staged publish, never a rollback, private staging, clean-up,
lease bookkeeping or worker outcome write. Unsubscribe is idempotent and does
not close a channel that an in-progress notification may still use. Writes by
other processes are discovered by polling.

Each round selects through the store API above and builds
`core.TopicEmbeddingText` from the selected keys and exact value bytes. It
takes the longest in-order prefix within both `TopicEmbedMaxInputs` (32) and
`TopicEmbedMaxBytes` (65,536 bytes of embedding text). The input cap matches
the client's 32-input batch size; the byte cap keeps a request under TEI's
default 2,000,000-byte payload limit even with JSON escaping.
Every call, including every split single-input call, is a separate batch at
its selected Topic work or backlog rank through [the gate](topics-embedder-gate.md#the-embedder-gate),
with `core.WithNoTruncation`.
No truncated embedding is stored. Values and keys go only to serve's resolved
local embedder. The worker trusts the selection's recorded current Topic model
and does not compare it with the embedder's reported model; startup's
[model reconciliation](topics-storage.md#the-current-topic-model) owns that choice, including
the incoming model during the message upgrade.

`ClassifyTopicEmbed` classifies the answer before producing store outcomes:

| Class | Condition and outcome |
|---|---|
| Success | Exactly one store-dimension vector per input, with finite components |
| Refused whole | Only HTTP 400, 413 or 422; a single-input refusal fails that value immediately |
| Malformed | An undecodable answer (rejected status 0), wrong vector count or dimension, or a nonfinite component; a single input is charged only after the raw embedder probe succeeds |
| Unavailable | Other 4xx (including 429), 5xx, transport errors and timeouts, or a failed probe after a single malformed answer; no attempt or charge for that call |
| Shutdown | The worker's own context ended; abandon the round's collected outcomes |

The message worker's `rejectedStatus` is unsuitable here: its status-zero rule
does not distinguish malformed Topic answers from explicit input refusals.
Refused or malformed multi-input batches split into single-input calls in
original order before charging any value. One oversized or malformed input
therefore cannot fail its otherwise acceptable batch mates. If a split later
encounters unavailability, already completed, independently classified outcomes
may commit; the unavailable call and unvisited inputs have no outcome. Shutdown
drops the collected batch before writing. Each admitted gate handle completes
immediately when its embed returns, before classification, probes or outcome
writes; deferred completion covers cancellation and panic too. No database
transaction spans a gate wait, embed or probe. Mixed outcomes use the atomic,
conditional, spaced store write above.

Unavailability pauses further selection and embedding, while the independent
phase checker continues. The processing loop
waits 100 ms before its first raw probe, doubles the worker-clock delay after
failed probes, and caps it at 5 seconds. A successful probe clears that pause;
write wakeups cannot bypass it, and no gate handle is held while probing or
waiting. This transient probe backoff is distinct from failed values' durable
1-to-30-minute retry times on the store clock. `TopicEmbed.Round` is the
synchronous single-round test entry point: while paused it probes once before
selection and never sleeps for the loop's probe backoff.
