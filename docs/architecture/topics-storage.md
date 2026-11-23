# Topics: storage, isolation and liveness

Part of the [Topics design](topics.md), which indexes every section. The Topic tables and indexes, owner scoping, the current Topic model, the derived backlog, the awaiting-purge count, the KNN forms and the one liveness definition. Background embedding is in [topics-embedding.md](topics-embedding.md).

## 10. Storage and isolation

Topic data lives in its own tables in `recall.db`, created by migration
[`015_topics.sql`](../../internal/store/migrations/015_topics.sql), whose header
documents its column and index definitions. Topic tables are separate from message
tables; the flip's embedding-state write is their one upgrade-engine
connection. In prose:

- **Owner record.** One row per owner that has ever written a Topic: its
  identity (compared bytewise), the usage counters (Topics, values, bytes), the
  Topic counter, the internal owner number, the write lease and its stage,
  and the awaiting-purge count below.
- **Topic record.** One row per Topic: its owner, an owner-local number, its
  state (live, staged, deleted or merged), its key version, its position
  counter and its live value count and bytes.
- **Key record.** One row per key of a live or staged Topic: the written form,
  the folded form, the place in key order and the byte length. A folded key is
  unique within an owner, which is what resolves a key to its Topic.
- **Value record.** One row per stored value: the exact bytes, length, 64-bit
  hash, the stored Topic and position, a value number, the stage marks and the
  embedding facts.
- **Stage record.** One row per staged write: its kind, the Topics it acts on,
  its state (staging, published or abandoned) and the deltas its publish
  applies (§9).
- **Shared records.** A vector table with one vector per value and model, the
  Topic embedding state, the batch-spacing record (§15) and the key-version
  counter. An add never writes a vector.

[`017_topic_worker_selection.sql`](../../internal/store/migrations/017_topic_worker_selection.sql)
provides `topic_values_by_owner_number`, the index used by phase checks
on `(owner_id, value_number)`, partial on `failed IN (0, 1)`.
That predicate covers
the entire CHECK-constrained failed-state domain. Each traversal states it
explicitly so this access path serves its owner-qualified ordered pass while
other Topic reads retain their point, length and count plans. This forward
migration supports the approved background read-only checks exception in §14.
[`018_topic_keychange_selection.sql`](../../internal/store/migrations/018_topic_keychange_selection.sql)
and [`019_topic_seek_paths.sql`](../../internal/store/migrations/019_topic_seek_paths.sql),
with [`020_topic_embed_ranges.sql`](../../internal/store/migrations/020_topic_embed_ranges.sql),
provide the selection and sparse-state indexes below. Together with the
owner-prefixed failed index, the nonfailed indexes partition ordinary selection
into disjoint ranges (§14).

| Index | Columns, in order | Partial predicate |
|---|---|---|
| `topic_values_nonfailed_by_owner_model` | `owner_id, vector_model, value_number` | `failed = 0 AND owner_id IS NOT NULL` |
| `topic_values_nonfailed_by_owner_model_outcome` | `owner_id, vector_model, first_outcome_phase, value_number` | `failed = 0 AND owner_id IS NOT NULL` |
| `topic_values_nonfailed_by_topic_model` | `topic_id, vector_model, vector_key_version, position` | `failed = 0 AND vector_key_version IS NOT NULL` |
| `topic_values_failed_by_state` | `failed, retry_due_ms, owner_id` | `failed = 1` |
| `topic_values_failed_by_phase` | `failed, latest_attempt_phase, owner_id` | `failed = 1 AND latest_attempt_phase IS NOT NULL` |
| `topic_values_removed_by_state` | `removed, owner_id` | `removed = 1` |
| `topic_values_collapsed_by_state` | `collapsed, owner_id` | `collapsed = 1` |

Migration 019 rebuilds the two indexes from 018 with applicability guards.
Owner equality proves the owner guard; the awaiting key-version range proves
the key-version guard. Unqualified model/backlog queries prove neither, so they
retain model-range seeks through 015's indexes. The separate failed-phase
index requires a non-NULL latest-attempt range, keeping failed retries on their
due-time order without an added sort. Sparse state predicates seek directly
to failed, removed or collapsed entries; 015's owner indexes remain available.
Migration 020 adds the owner/model/outcome index for upgrade priority checks
and ordered backlog prefixes (§14). Its owner guard likewise keeps unqualified
model reads on their model-prefixed indexes.

**Forward index repair.** Migration 019 is the narrow exception to the
rule against changing existing schema objects: it rebuilds these two indexes.
A forward migration must repair databases that already applied
018, and the guards prevent full partial-index scans on global paths.
Migrations 015–018 remain immutable. This changes no logical rows, table
constraints, read bounds or write/vector/spacing limits.

**Owner scoping is structural.** Except for the cross-owner reads below,
Topic value and index statements take the owner's internal number and apply
it in the same statement as any match, count or `LIMIT`, never as a filter
after the read. The number is resolved from the
identity by one lookup, is never exposed in a response, cursor or error, and
names the owner's indexes. The identity is only ever a statement argument, so no
error text holds it. Foreground owner-data reads and writes never span owners,
except admin's two cross-owner reads (the owners listing and status's totals,
§18). Background ordinary-work and backlog selection, the phase-end check,
the vector-pass batches, and the clean-up and expired-lease sweeps are also
sanctioned cross-owner reads. [Semantic Catch-Up accounting](semantic-search.md#semantic-catch-up)
is a cross-owner status total. Vector passes use bounded primary-key ranges
under their write transaction; selection and phase checking compose
owner-qualified value passes in one snapshot (§14), never an unqualified cross-owner value
index. The embedding-state record, batch-spacing record and key-version counter
are service-wide bookkeeping shared across owners. KNN binds the resolved
owner identity as its vector partition. Vector point deletes derive their
keys from owner-scoped value reads (§19), the vector passes' sanctioned
cross-owner ranges ([Vector-pass store APIs](topics-embedding.md#vector-pass-store-apis)), or compaction's transaction-local slot mappings
([Vector space](topics-remove-cleanup.md#vector-space)).

**Two lexical indexes per owner.** bm25 statistics are table-wide, so each
owner has its own value index and its own key index, both FTS5 tables with the
tokenizer of `search_fts` (`unicode61 remove_diacritics 2`).

- The value index holds one row per stored value, live or staged, its row id the
  value number and its text the value's bytes. It is written in the transaction
  that stores or stages the value.
- The key index holds one row per live Topic, its row id the Topic's internal
  number and its text the Topic's keys in key order, written form, separated by
  a line feed. A created Topic's row is written in its visible commit, rewritten
  whole in every visible commit that changes the Topic's keys (§22) and deleted
  in the one that deletes the Topic (§19).

Both are created in the transaction that creates the owner record, so an owner
record never exists without them and a rolled-back creation leaves neither. They
are named from the internal owner number alone, by one function, so no name
carries an identity. They are never shared between owners, and never dropped
while the owner record exists. Two handles creating one owner at once serialize
on the write lock: the second finds the record and creates nothing.

Connection initialization loads this per-owner schema even for singleton
bookkeeping reads. The store selects the pinned source-built SQLite bundle
whose hash guard avoids rebuilding an already sufficient capped allocation;
its provenance, maintenance constraints and rebuild procedure live in
[internal/sqlitewasm](../../internal/sqlitewasm/README.md).

**Connection page cache.** `store.Open` configures every pooled connection,
including connections opened later, with an 8 MiB SQLite page-cache allowance
(`cache_size=-8192`). It is derived from two `TopicChunkSlots` vector chunks
of `EmbeddingDim` four-byte floats. One chunk is 4 MiB; retaining its overflow
pages avoids repeated reads when vec0 reopens the vector blob for each point
insert near the chunk's last slots. The allowance belongs to each connection,
not each owner or store, and is allocated as needed. It is about 6 MiB above
SQLite's default allowance per active connection; other SQLite and WASM memory
is additional.

**Who touches the tables.** Only the Topic operations, status's Topic
figures (§18), serve's Topic model reconciliation and its clean-up and
expired-lease sweep (§20), the Topic vector passes, and the Topic embed
worker's selection, outcomes and phase-end store APIs
([topics-embedding.md](topics-embedding.md)), and
[semantic Catch-Up](semantic-search.md#semantic-catch-up) entry, end rechecks
and snapshot reads do. Edit and delete
propagation, connector cycles and orphan clean-up never read or write a Topic
table, and the chunk and summary workers never read one. The model upgrade
engine's sole exception is the flip's conditional embedding-state write below.

**Durability.** A Topic write commits its visible effects before returning
success: a crash of the recall process afterwards loses nothing. A crash of any
staged write before its publish leaves nothing visible (§9).

### The current Topic model

The durable `topic_embedding_state` singleton records the current Topic model:
the model used to judge a value's recorded vector and searchable state (§18),
and one of the models whose vectors a purge deletes (§19). At an upgrade or
resume start it is the configured incoming model, even while the active message
model is still the outgoing one. Keeping it in the database gives one-shot CLI
searches the same incoming Topic model as serve. `store.ReadTopicEmbeddingState`
reads the whole record in the caller's snapshot;
`ReadTopicEmbeddingStateFromDir` opens only an existing database, read-only,
and never creates or migrates it.

Migration 015 seeds a steady record with no current model and an empty model
list. With none recorded, no live value has a current-model vector; the
state rules below still distinguish pending and failed values (§18). The
search refusal is described in [Modes and the refusal](topics-search.md#modes-and-the-refusal).

The record holds these related facts:

| Field | Meaning |
|---|---|
| Current model | The model Topic reads use; never a member of the model list |
| Phase | `steady`, `message_upgrade` or `topic_reembed` |
| Phase number | Advances once for an upgrade start and once for its Topic phase start |
| Upgrade start number | The phase number saved at upgrade start, retained across the flip |
| Model list | Other models whose Topic vectors may still exist |
| Stale-vector note | The current model when it became current from the list; otherwise empty |
| Deletion and stale pass progress | Last fully completed value numbers, belonging to their list and note; NULL starts at the first row |

The start number distinguishes values first given an embedding outcome before
an upgrade from those first given one during it. The phase and progress fields
are durable bookkeeping; recording `topic_reembed` does not itself process values.

With semantic search on (including when the key is absent),
`Runtime.StartTopicBackground` runs `worker.ReconcileTopicModel` synchronously
after routing, and after a cancel has cleared the message upgrade row. It
commits before the Topic clean-up worker and its expired-lease sweep start,
then the vector-pass worker starts, followed by the Topic embed worker when
an embedder resolved, before `upgrade.Run`. The embed worker does not wait
for the sweep to finish. Thus the incoming model is recorded before any
Topic embedding with it, and the engine never waits for this start write.
For off startup, see [Semantic search switch](semantic-search.md#semantic-search-switch).

Reconciliation reads the singleton once under the write lock and applies at
most one write on that snapshot. It does not scan Topic values or indexes or
wait for the clean-up worker's first sweep. In the table, **active** is the
durable message model after routing and **incoming** is the configured model.

| Routing decision | Recorded phase and model | Reconciliation |
|---|---|---|
| Normal, first-run or cancel | `steady`, current equals active | Keep the whole record |
| Normal, first-run or cancel | `steady`, current differs from active or is absent | Make active current using the list-and-note rule; preserve phase and numbers |
| Normal, first-run or cancel | `message_upgrade`, current equals active | Start `topic_reembed` and increment the phase number; preserve every other field |
| Normal, first-run or cancel | `message_upgrade`, current differs from active | Abandon the upgrade: make active current using the list-and-note rule and return to `steady`; preserve phase and start numbers |
| Normal, first-run or cancel | `topic_reembed` | Keep the whole record |
| Upgrade or resume | `message_upgrade` for the same incoming model | Keep the whole record, including progress and numbers |
| Upgrade or resume | Any other record | Supersede it: apply the list-and-note rule for incoming, set `message_upgrade`, increment the phase number and save that number as the upgrade start number |

A config reverted to the active model mid-upgrade routes to cancel; a Topic
record still targeting the abandoned model takes the abandoned row above and
returns to steady. An upgrade or resume decision targeting the active model
uses the same incoming-model rule defensively, but actual routing produces
cancel instead; no Topic phase after such a reverted resume is assumed.

**The list-and-note rule.** In one bookkeeping write, remove incoming from the
list, add the outgoing current model when it is present and different, and
make incoming current. Set the note to incoming exactly when it came off the
list; otherwise clear it. The current model is never listed, and outgoing
models stay listed while their vectors may still exist. For example, after
model A gives way to model B, A is listed. Switching back to A while it is
listed removes A, lists B and sets the note to A. If A has already left the
list, switching back lists B and leaves the note clear. The note records that
old vectors of the newly current model may still exist without current value
metadata. Pass progress belongs to its list or note: every write setting or
clearing the note, or adding a model, discards both progress positions, even
when a note's text happens to stay equal.

**The flip.** In the same real-table transaction that changes the active
message model and clears the message upgrade row, `upgrade.Flip` conditionally
starts `topic_reembed` when the Topic record is in `message_upgrade` for that
target. It increments only the phase number and preserves the current model,
list, note, start number and pass progress. The defensive `ErrNothingToFlip`
branch applies the same conditional write while clearing the upgrade row.
A nonmatching Topic record is untouched; a storage error rolls back all of
the transaction's changes. This singleton write is the engine's only Topic
write and waits for no Topic work, owner lease or batch spacing. No transition
writes a value row, lexical index or vector. A later normal start finding
`message_upgrade` for an already active incoming model makes the same phase
start through reconciliation.

On a degraded on start without a resolved embedder, reconciliation reads and
writes nothing; clean-up, vector passes and every operation other than
semantic and hybrid search still run. Any reconciliation failure stops
startup before Topic background work and the upgrade engine start.
`OpenRuntime` never reconciles this record; neither does a one-shot CLI call.

The binary can reach this degraded on path with a valid explicit
`model_config.yaml`: an unresolved client gives an indeterminate config probe,
and normal, first-run and cancel routes can continue degraded. First-run
initialization records the declared message model but does not reconcile a
Topic model without an embedder. Upgrade and resume still require one. The
[startup routing contract](model-upgrade.md#2-startup-routing) preserves
configuration validation and resolver-error priority.

### The derived backlog

During `message_upgrade` and `topic_reembed`, a backlog member is a live
value whose non-NULL first-outcome phase number is below the recorded upgrade
start number: a value that had a vector of any model, or was failed, when the
upgrade began. A NULL first outcome, an outcome equal to or above the start
number, and the `steady` phase never qualify. Membership is derived by the
shared predicate in `topic_embedstate.go`; the upgrade-start write touches no
value row.

Backlog members are never pending. During the message upgrade, a member with
no incoming-model vector counts in its owner's `not_yet_searchable`, failed
or not. Having an incoming-model vector makes it searchable even while it
remains a backlog member. Status derives these facts from value rows and the
state record, never the vector table (§18).

Topic values are outside `EnterUpgradeMode`'s total, the message re-embed
loop's done count, the `upgrade` status block and its reason text. Message
upgrade completion never waits for Topic work. Every Topic call keeps
answering under its own availability checks, on CLI and MCP, and receives no
upgrade reason. From the upgrade's start, semantic and hybrid searches use
the incoming model; old-model vectors never supply a semantic rank (§25).
The Topic embed worker processes new values and values still pending at
upgrade start with the incoming model. Key-change re-embedding is suspended
during the message upgrade. A member without an incoming-model vector is
embedded once in the [Topic re-embed phase](topics-embedding.md#the-topic-re-embed-phase), from its
keys then. A value that already has an incoming-model vector keeps it and is
re-embedded as ordinary Topic work after the message upgrade completes. Once
that vector uses the current keys, no further incoming-model backlog embedding
is needed.

### The awaiting-purge count

`topic_owners.awaiting_purge` is exactly the number of the owner's once-live
value rows that are no longer live and still await physical deletion. It is
kept after every committed transaction without reading vector records. A row
staged by an unpublished or abandoned add was never live and never embedded,
so it never counts. Unpublished or abandoned remove and collapse marks do not
make a live row count either (§11).

Visible remove, last-value remove and delete commits, staged-remove publishes,
and merge collapse commits or publishes raise it by the once-live rows they
leave non-live. Rows deleted inline leave no increase. A row already non-live
is never counted twice. The shared purge primitive lowers it by exactly the
once-live non-live rows it deletes, including earlier awaiting rows removed by
an inline commit, clean-up batches and physical merge completion. A staged
publish can raise and lower within the same transaction. Clearing abandoned
marks or moving live merged-in rows changes nothing. An underflow fails and
rolls back the transaction; it is never clamped.

Lowering comes from the existing set value-row DELETE's `RETURNING` facts,
with Topic and stage bookkeeping lookups, not another value-row scan or a
vector read. The count includes awaiting rows with no vector, so it may
over-state the number of non-live values with vectors but can never
under-state it. A zero count supplies the non-live-vector safety fact for
partition-only KNN below; the stale-vector note must also be clear. The
independent verification reads in `topic_awaiting.go` compare
the stored count and a recomputation in one read-only snapshot; they are never
request-path reads and the state-directory form creates or migrates nothing.
`TestOnlyReconcileTopicAwaitingPurge` is solely for manually seeded test setup,
never production upkeep or verification of a production operation.

### Vector partitions and KNN forms

`topic_knn.go` is the sole construction site of Topic vec0 KNN. Every
statement binds the resolved owner and the snapshot's current Topic model as
partition keys. No top-k spans owners. Candidates are the owner's live
in-scope values whose rows record a current-model vector; the shared liveness
and merge placement determine their Topic and visible position.

Cross-Topic KNN starts partition-only when the awaiting-purge count is zero,
the stale-vector note is clear and the requested depth is at most 4,096.
Otherwise, and for every within-Topic search, it passes the candidate vector
keys as one JSON array through
`json_each`. The same statement restricts those keys to entries present in
`topic_vectors_rowids`: sqlite-vec v0.1.6 can silently return no KNN hits if an
IN-set includes absent keys. An empty set never widens to an unrestricted read.

While the note is set, every search in the current model uses the IN-set,
within one Topic and across Topics, even with a zero awaiting-purge count.
Stale vectors of a model that became current from the list can remain for
value rows that no longer record that model; partition-only KNN could rank
them. Both forms return exact results.
After the [stale-vector pass](topics-embedding.md#vector-pass-store-apis) clears the note,
cross-Topic searches return to the partition-only form when awaiting-purge is
zero and the depth permits it.

The current model, note, count, candidates, KNN statements, not-yet-searchable
count and hybrid's lexical leg share one read snapshot. Reads deeper than vec0's
4,096-per-statement limit use successive IN-set statements over candidates not
returned earlier, giving exact top-k without repeats. Equal-distance cuts
expand before applying score descending, folded display key ascending and
visible position ascending, independent of internal numbering. A shallow
partition-only read first overfetches and can expand to 4,096; if a tie needs a
deeper effective read, continuation uses the remaining candidate IN-set. This
follows the same deep-read rule even for a shallow requested depth; the
store's verification report then records `in_set`. Smaller tied cuts can
remain partition-only. A requested depth of exactly 4,096 with more candidates
also requires an IN-set continuation for boundary lookahead, even when the cut
is untied; the effective read crosses 4,096 and the report records `in_set`.
An unmappable KNN hit is an invariant error, never a
silently dropped result. Internal value numbers, owner numbers and row IDs do
not leave the store.

Every KNN statement reads every chunk of its partition, so depth paging repeats
that scan. [Vector-space clean-up](topics-remove-cleanup.md#vector-space) bounds the retained chunks;
its outstanding-work verdict is separate from the awaiting-purge count and
never selects the KNN form. The 1 s search target (§26) does not guarantee
latency for an arbitrary number of deep-read statements. Measured results
belong only in the external run record.

## 11. Liveness

Ordinary Topic reads, counts, checks and results cover live Topics and values.
Liveness is decided in one place, `internal/store/topic_live.go`, in a set
form (a predicate for statements that filter rows) and a row form (for a caller that
holds a row), which a test pins equal over every combination of stage state,
marks and Topic state.

[Semantic Catch-Up](semantic-search.md#semantic-catch-up) uses the shared
final-non-live rule, `topicValuePurgeSQL`, for completion. Its accounting is
distinct from ordinary read visibility.

- A Topic is live when its state is live. A deleted Topic is not, so no value
  stored under it is, whatever its own marks.
- A value is live when no unpublished or abandoned stage staged it, no
  published stage removed or collapsed it, no visible commit marked it removed or collapsed
  (a mark with no stage), and its stored Topic is live or is merged into one that
  is. Only a published stage's marks count; a mark of a stage still staging or
  abandoned is not in force, and a visible commit's mark is in force at once.
- A live value stored under a merged-away Topic belongs to its live into-Topic,
  at its stored position plus that source's merge offset. The source's keys have
  moved to the into-Topic, so those keys address the survivor. Liveness and
  placement are shared by ordinary reads, lookups, counts and clean-up discovery;
  a live merged-in value is never eligible for purge. Placement is one level deep (§23).
- So a staged write's rows are not live until its publish, and the rows of an
  abandoned stage never become live. A created Topic is not live while staged.
- A staged remove works the other way round: its marks carry the stage, a
  value it marked stays live while the stage is staging, and every one becomes
  not live at the publish commit, together with the count and usage changes.
  An abandoned remove stage's marks never take effect, so its values stay live;
  clean-up later clears the marks. A staged remove of every live value of a
  Topic marks nothing; the publish's deletion of the Topic hides them.
- A staged merge's collapse marks also carry the stage. They collapse values
  only when the stage is published, atomically with the merge's placement,
  keys, counts and usage. Staging or abandoned merge marks have no effect on
  any read, count or check; their source values stay live until a visible
  change makes them non-live.
- Value-index statistics also include non-live rows: bm25 counts every row in the
  index, live or not, so search scores can shift while staged or purge-pending
  rows exist (§21).
- The usage counters change only in visible commits (a single-transaction
  add's commit, a remove's, a delete's, a merge's and a publish) and always equal the totals
  recomputed from live rows. Remove and delete are in §19.
