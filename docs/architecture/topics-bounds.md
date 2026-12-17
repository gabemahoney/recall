# Topics: key pipeline, bounds, spacing and performance

Part of the [Topics design](topics.md), which indexes every section. The key pipeline, the row budget, the read bounds, batch spacing and the performance targets.

## 12. The key pipeline and the Unicode freeze

`internal/topickey` is the one implementation of the Topic key pipeline. Every
Topic operation, the store and the tests turn a raw key into its written and
folded forms through `topickey.Parse`, and nothing else computes them. A second
implementation, however close, would let stored folded keys and the folded forms
of incoming keys drift apart, splitting or joining Topics and leaving stored
keys unaddressable. The package is a leaf: it imports only the standard library
and `golang.org/x/text`, so `internal/core` and every store can import it.

**The steps.** In order, on one raw key:

1. Trim: leading and trailing characters with the Unicode `White_Space`
   property are removed. Nothing inside the key is touched.
2. Validate the trimmed form, stopping at the first rule it breaks (below).
3. Written form: the trimmed form, byte for byte. It is what a Topic displays.
4. Folded form: NFC normalization of the written form, then full case folding
   with the default (non-Turkic) mappings.

Two keys are the same key exactly when their folded forms are byte-identical.

**The check order.** The trimmed form is checked for: empty (an all-whitespace
key reports this first), not valid UTF-8, then a character of general category
Cc or Cf (U+0000, a tab or newline inside a key, U+200B, U+202E, U+FEFF and an
emoji sequence's zero-width joiner among them). A refusal is a typed error whose
text is the caller's parameter label, a colon and the rule text, and never holds
a byte of the key. The three rule texts are exported constants in the package,
the single source: the core error catalogue (§3) references them and never holds
a copy. The labels are `key`, `into_key`, `from_key` and `aliases[<i>]`.

**What is not normalized.** Only trimming, NFC and case folding change a key.
Accents (`Example Persón` and `Example Person` are two keys; NFC composes a
decomposed accent in the folded form only), internal whitespace (runs of spaces,
U+00A0 and U+3000 are kept) and punctuation are kept as written. There is no
fuzzy, phonetic or prefix matching, no compatibility (NFKC) normalization and no
lookup of posters or names: a key is never resolved to a person. This differs on
purpose from `internal/namenorm`, whose lookup form for poster names applies
NFKC, strips accents, collapses internal whitespace and drops a leading `@`. The
two packages share no code and neither calls the other.

**The 15.0.0 freeze.** Every Unicode data source the pipeline uses is pinned to
Unicode 15.0.0: `White_Space`, Cc and Cf from the standard library's `unicode`
package, NFC from `golang.org/x/text/unicode/norm` and full case folding from
`golang.org/x/text/cases`. The package reports each source with the version its
provider declares, and any source the pipeline adds joins that list. Stored
folded keys are never recomputed, so a Unicode change must never split or join a
stored Topic.

- A guard test fails the build when any reported source is not 15.0.0, when any
  of the five sources is missing from the list, or when the package's version
  constant is not 15.0.0. It compares against its own literal, so editing the
  constant cannot satisfy it.
- A golden table pins outcomes for a fixed character set whose folding depends
  on the 15.0.0 data and on folding being full, non-Turkic and after NFC: U+00DF
  and U+1E9E fold to `ss`; capital, small and final sigma fold to small sigma;
  U+0130 folds to `i` followed by U+0307, and `I` folds to `i`, never to dotless
  i; characters assigned after 15.0.0 (such as U+A7CB, U+10D50 and U+2EBF0) are
  accepted and fold to themselves.
- When the guard fails, typically after a Go toolchain or `golang.org/x/text`
  upgrade, never relax the guard, its literal or the golden table. The package
  must carry the 15.0.0 data itself, so its results stay those of 15.0.0
  whatever the toolchain ships.

**As the add implements it.** Add parses `key` first among its parameters at
tier 5. The written form is stored byte for byte as the display key of a Topic
the add creates. The folded form resolves the key through the unique
`(owner, folded)` index to one of the owner's live Topics, and a fold-equal key
of a live Topic appends to it and never changes its display key. A key's
validity texts are core constants built from the package's. Alias add and alias
remove use the same pipeline and add the streaming check of §22.

## 13. The row budget

Every Topic transaction and Cutover Purge batch changes at most
`TopicRowBudget` rows across its budgeted tables. Topic work counts the value
table, the owner's value lexical index and the vector table. The purge counts
`items`, `chunks`, their shared `search_fts`, `annotations`, `connector_items`,
`item_conversation_counts`, `connector_thread_state`, `service_metadata`,
`conversation_ingest_state`, `memberships`, `membership_snapshots` and
`conversations`, plus message vectors under the existing `vectors` class.
The rows outside the budget are the bookkeeping rows, named by a closed set in
the transaction wrapper (the owner record, at most two Topic records, the stage
and lease records, the embedding state, the batch-spacing record, the key rows
of at most two Topics, the owner-index creation, `connector_purges` and
`connector_purge_conversations`), and the key documents, the only rows of the
owner's key index. Message rows never count as purge bookkeeping. The constants
are defined only in `internal/store/topic_txrecord.go`.

**Why.** SQLite has one write lock, and a message query writes its query-log row
synchronously, so a Topic transaction that held the lock for long would delay
message search. Bounding the rows is designed to keep every hold within
`TopicHoldLimit`, checked at the 25,000-value scale by the
[release check](#26-performance-targets). This remains a design target until
an authorized real run records its result. Every accepted add fits the row
budget because a value costs two budgeted rows and the supplied-item limit
is 500; a read-bound fallback can still require staging (§9).

**Vectors.** Vector rows are deleted only by primary key, so a transaction
removes at most `TopicVectorCap` vectors that exist, and a visible commit at
most 64 (the inline vector limit, §19) because it does the rest of its write
in the same transaction. Purge and physical merge batches use a smaller
[operating allowance](topics-remove-cleanup.md#batches) to leave write-lock headroom. Compaction has
an independent ceiling of 64 moved vectors per batch. A chunk deletion's two
shadow rows count as vector-table rows toward the row budget. A single add
never writes a vector.

For the Cutover Purge, `TopicVectorDeleteAllowance` in
`internal/store/topic_txrecord.go` is the smaller of `topicVectorDeleteBatchLimit`
and `TopicVectorCap`. Admission reserves one vector slot per deleted item and
chunk for each model in the transaction-local set, even if no vector exists.
The set contains the active model and, during an upgrade, its target. A legacy
upgrade row with no recorded target adds every model found by bounded
`embeddings_rowids` index ranges for the batch's candidates. Deletes remain
prepared point deletes by derived row key. The allowance bounds reservations;
actual removals may be fewer. `ErrTopicVectorAllowance` is a rollback backstop;
admission sizes batches to fit.

**The wrapper.** Topic writes and `connector_purge_batch` use the transaction
wrapper, except the flip's singleton write described below. Each statement
declares its table class (the Topic or message classes above, the owner's key
index or bookkeeping), its kind and the rows it changed. Trigger effects count too:
each deleted item changes `item_conversation_counts` once, including the last
item's deletion of the count row. A `Triggered` entry records that change
without another SQL statement; it counts toward the row budget but not the
one-set-statement-per-table check. Item and chunk FTS deletes share one set
statement against `search_fts`. The wrapper enforces the budget as a backstop: a
statement that takes a transaction past it fails with `ErrTopicRowBudget` and the
transaction rolls back. The error maps to an error tier and is never control
flow; code sizes its batches so it never fires. The flip's conditional phase
start belongs to the message transaction's commit boundary, so it opens no
Topic transaction and emits no `TopicTxStats`. It can change only the embedding
singleton, with no value, index or vector work; its atomicity is verified with
the active-model and upgrade-row changes together.

**The transaction record.** Each wrapped write transaction yields exactly one
record, a rolled-back one included, except a successful embedding-state
reconciliation that needs no write emits none. A record holds the transaction's
kind, every statement in order with its class, kind and rows, the value rows
it read, when it began (the lock taken) and ended (commit or rollback), the lock hold, whether it
committed, whether it performs physical merge work (`MergeWork`), whether it was
an early spacing attempt (§15) and, for a batch, the
end it wrote into the batch-spacing record. Purge records also hold
`VectorsReserved` and `VectorModels`, the model count, including inferred
models under a legacy upgrade row; `VectorsRemoved` counts actual removals.
Every field is a number, a time, a boolean or a member of a closed enumeration.
Records and accounting diagnostics carry no instance, source, scope, native ID,
key, model ID, message content, credentials, value, owner or cursor text.
Tests prove the row budget, vector cap and spacing from the shared record,
never from counts they compute themselves. `CheckTopicTxPurgeAccounting`
checks reservations, trigger effects and bookkeeping (`TopicRulePurgeVectors`,
`TopicRulePurgeTriggers`, `TopicRulePurgeBook`). `CheckTopicTxPointDelete`
rejects chunk-id vector deletes for purge records: message vectors require
point deletes. `CheckTopicTxUntagged` checks deterministic bounds and records
holds; only release tests and opt-in measurements check `TopicHoldLimit`
with `CheckTopicTxHold`. The purge's release workload covers chunk, item and
tail batches. Neither the untimed purge model nor ordinary tests prove a
wall-clock ceiling. The served pass restart checks bounded `worker_write`
row work and a loose 5-second gross-regression backstop, defined in
[test-writing-topics.md, Store tests and transaction records](../guides/test-writing-topics.md#store-tests-and-transaction-records).
That backstop is no performance target. The release check (§26) retains the
`TopicHoldLimit` ceiling under the full real-model workload.

`LockHold` uses elapsed wall time from a successful transaction begin through
commit or rollback; time waiting to begin is excluded. `Began` and `Ended`
enclose that interval. For `worker_write`, the deferred checkpoint described
below runs after both timers stop. The record therefore measures the
transaction, not the whole store call or subsequent maintenance. Host
descheduling while the transaction is open still counts: bounded database
work cannot guarantee an absolute wall-clock ceiling under arbitrary OS
scheduling.

**Worker checkpoints.** A `worker_write` attempt pins its actual pooled
connection and replaces that connection's automatic checkpoint hook while
the transaction runs. The hook records whether a successful main-database
commit reaches the connection's original `wal_autocheckpoint` threshold.
After commit or rollback and the hold measurement, the runner restores that
threshold, runs a due passive checkpoint and returns the connection to the
pool before publishing the transaction record. An observer may therefore
borrow the connection even with a one-connection pool. Early spacing exits,
errors, cancellation and panics also release the pinned connection and
restore its policy if the connection survives; a discarded connection is
replaced through normal store initialization. A disabled automatic
checkpoint stays disabled. Other transaction kinds keep their ordinary
checkpoint behavior.

The passive checkpoint does not wait for readers or writers or hold the WAL
writer lock, so another writer can commit during its database sync. It can
still delay the worker call and its observer. A busy checkpointer is tolerated;
post-transaction maintenance failures emit a fixed stderr diagnostic without
submitted data or SQLite error text. They do not change the transaction's
error, committed state or applied/discarded outcome counts, so a committed
embedding outcome is not retried as a failed write. A connection already
discarded after cancellation needs no restoration and emits no maintenance
warning.
WAL mode and `synchronous=NORMAL` remain the store's durability policy.

The `chunk_deletion` record carries each deleted chunk's id, valid-slot count
and the partition's newest chunk id. The `compaction_batch` record carries the
actual source chunk id and the partition's pre-batch slots and valid-vector
count.

The kinds are a closed set. A batch kind is spaced (§15); a visible commit makes
a write's effect visible to callers; a publish is both. The two background
read-only kinds have separate record rules in §14 and are rejected by the
write runner. `phase_end` is a batch and not a visible commit.
A single-transaction add
is a visible commit and not a batch, as are a single-transaction remove and a
delete (§19) and a single-transaction merge (§23). A lease release, test seeding
and the `embedding_state` reconciliation are neither. A changed reconciliation
records one bookkeeping UPDATE and no value rows.

The store hands each record to an observer when one is set (a test's hook) and
appends it to the file named by `RECALL_TOPIC_TX_LOG` when that variable is
set; with neither, nothing is kept. Each store reads the variable once, at open,
so serve and the CLI need no wiring. The file form is one compact JSON object
per record per line, written in one call to a file opened for append with mode
0600, so lines from several processes never interleave; times are RFC 3339 UTC
at nanosecond resolution, so the lines of several files merge by the begin time.
If the file cannot be opened or written, the transaction's outcome is unchanged:
the store prints one line to stderr naming the variable, the path and the error,
turns the log off for that handle and goes on.

## 14. The read bounds and the hash index

Beyond single-record reads, a Topic write transaction or ordinary read snapshot
reads at most 1,000 value rows (`TopicValueReadBound`). The wrapper holds a
per-transaction counter that lookups charge, and a read snapshot makes its own with the same
bound. No Topic write transaction scans a whole Topic or a whole owner.
Search has its own rule: lexical matching and semantic candidate
reads cover the owner's live scope rather than charging this counter
([The read bound](topics-search.md#the-read-bound); §25). Indexed owner-scoped background read-only checks
have the narrow exception below. It changes no user-facing read bound.

**The hash.** Every stored value carries a 64-bit hash of its exact bytes,
computed by one function (FNV-1a, written out in the store, not seeded and the
same in every process and run). It is never changed in place, because a by-bytes
lookup finds a value only through the hash it was stored with.

**By-bytes lookups.** An add's already-present check, a remove's matching of
its values and a merge's collapse check read through the index on (stored Topic, hash), with the owner in the
same statement. A hash match is only a candidate: the lookup compares the bytes of every candidate in Go, so two
values with one hash are told apart and a collision never reports a value that
is not there. Each match is returned with the row facts liveness depends on, and
liveness is decided by the shared definition (§11).
The lookup expands a resolved live Topic to its stored sources, including
merged-away Topics whose moves are outstanding. The largest-live-value lookup
likewise covers these sources; all entries in one lookup share its counter.

**The bound.** Every index entry a lookup reads counts toward the bound, whether
or not its bytes match. A lookup that would read the 1,001st entry stops and
returns `ErrTopicReadBound`. A single-transaction add that meets it rolls
back, having changed nothing, and runs staged, where its checks make the same
lookups in read snapshots within the same bound per snapshot (§9). A remove that
meets it rolls back and reports that it must stage (§19). So a lookup never
reads a whole Topic. The one known limit of this design is in
[When an add is staged](topics-staged-writes.md#when-an-add-is-staged). A single-transaction merge's source rows and collapse probes share one
counter (§23); its staged form separates the scans into bounded snapshots and
continues even one collision bucket across them ([The staged merge](topics-staged-writes.md#the-staged-merge)).
The key-side reads (a Topic's key rows, an alias add's named keys and its
largest-live-value lookup) are in §22.

**The continued walk.** Alias add and merge share a largest-live-value lookup
that walks the Topic's length index from the largest value down. In a read
snapshot it stops at the bound, and either staged operation continues it in the next snapshot
(§9): the walk's order is (byte length, value number), descending,
and the next snapshot resumes strictly after the last entry the previous one
examined. The resume is two statements, each one in-order index range with no
sort: first the rest of the cursor's own byte length, then the shorter lengths.
A single row-value comparison would seek only to the cursor's length and
re-read every entry of that length already examined, so the walk would pass the
bound again. Every snapshot reads at most 1,000 entries, the walk reads each
entry once, and the largest live value it finds is the one a walk with no bound
would find.

### Owner-scoped background read-only checks

**Background read-only checks** are one approved exception covering
only indexed ordinary-work selection, backlog selection and the phase-end
check. Each traversal is scoped to **one owner**, outside any write
transaction, with no write lock or owner lease. Each owner-qualified traversal
inspects at most one entry per stored value; a phase check may stop at its first
blocker. Phase checking uses migration 017's value-number stream. Ordinary
and backlog selection use the disjoint ranges below; a bounded heap supplies
global order, so traversal need not follow value-number order. Each
traversal's worst-case raw-entry count is that owner's stored rows: capped live values plus all rows not yet purged. The live
cap is not a fixed 25,000-row physical limit; deferred rows can add to it.
Excluded rows count too, and no ranges or model/phase groups are reread.

Each operation composes its owner-qualified streams in one consistent read
snapshot, never from an unqualified cross-owner value-index
scan. Owners are enumerated by primary-key keyset. A bounded heap retains only
the globally best requested candidates; the positive candidate limit is at
most `TopicValueReadBound` and bounds retained candidates, not raw entries
visited. The phase check evaluates both blocking predicates in the same pass
and keeps constant memory, reading neither value text nor vectors. Context
cancellation stops the traversal. All user-facing
1,000-entry read limits, write/read-under-lock limits, row budgets, vector
caps and 150 ms batch spacing remain unchanged; search keeps its separate
rule above.

**Ordinary selection's indexed ranges.** Nonfailed values without a current-model
vector use the guarded owner/model index (§10), in disjoint NULL, lower-model
and higher-model ranges. Failed rows use the owner-prefixed partial failed
index, whether or not their retry is due. Awaiting rows use the guarded
nonfailed stored-Topic, model and key-version range, below the effective Topic's current version;
owner-qualified Topic lookups include outstanding merge sources. These ranges
cannot overlap. Every inspected entry counts, including liveness exclusions;
fully embedded current-key rows need not be visited. Selection and status use
one awaiting predicate, and ordering compares effective merge placement in the
heap. The awaiting SQL has no `ORDER BY`, avoiding both a competing position
access path and an unbounded temporary sort.

The two partial indexes are a narrow schema deviation from the original access
path: adding an awaiting pass to a whole-owner stream would reread values, and
migration 015's full Topic/model/key-version index includes failed old-key rows
already read by the failed range. Excluding failures in the awaiting index and
partitioning the remaining owner/model ranges preserves the existing one-entry
bound without a new read-budget exception.

**Upgrade priority checks.** During an upgrade with a recorded start number,
ordinary selection uses migration 020's owner/model/outcome index. For NULL
and noncurrent models, it reads only NULL first outcomes or outcomes at or
after upgrade start, apart from one raw candidate used to discover each
noncurrent model. The indexed model seeks skip older outcome groups without
walking the old backlog. Each discovery candidate is evaluated and counted
once; continuation starts strictly after its exact model/outcome/value tuple.
There is no cap on discovered models or outcome groups. Failed rows and,
outside `message_upgrade`, awaiting rows retain their separate disjoint ranges
and ordinary selection order.

**Backlog prefixes.** Nonfailed backlog selection seeks the owner/model/outcome
index in NULL, lower-than-current and higher-than-current model order. Each
owner stops after the requested number of eligible nonfailed candidates;
later candidates from that owner cannot improve the global bounded heap.
Liveness exclusions still reach selection and count as raw reads, so an
excluded prefix may require a longer traversal. If fewer nonfailed candidates
exist, the owner's failed range is exhausted to rank due retries by due time
and value number. Failed entries count even when not eligible. No cursor or
cached progress is needed: a successful current-model outcome removes that
value from subsequent nonfailed backlog seeks, regardless of model-name sort
direction. Phase checks retain their independent owner stream.

**Query-plan contract.** Every pinned access to the real `topic_values` table
must be a `SEARCH`; a `SCAN` through any index, including a partial or covering
index, violates the contract. Index repairs must add no `ORDER BY` temporary
B-tree relative to the canonical plans. This constrains access paths, not the
number of entries in a sought range: an owner traversal can still inspect all
of that owner's capped live values plus unpurged rows, and admin counts can
read their selected cross-owner ranges (§18).

**Why this exception exists.** An accepted-row `LIMIT 1` can require 1,002
entry/liveness checks behind 1,001 removed values. A raw `LIMIT 1000` instead
returns only the excluded prefix forever in a stateless selector. Due-failed
selection has the same problem, and capping model/first-outcome group
discovery can omit the globally oldest pending value. For phase end, a
snapshot must distinguish 1,001 retained removed rows from 1,000 removed rows
followed by a live blocker at entry 1,001: the identical 1,000-entry prefix
cannot distinguish an end condition that holds from one that does not.
A background snapshot does not block writers; multi-snapshot continuation adds complexity
without a user-visible gain. The owner-qualified traversals preserve exact
selection order and progress and a sound phase check, with bounded memory.

**Read-only evidence.** Each owner's pass emits a
`TopicTxWorkerSelection` (`worker_selection_read`) or `TopicTxPhaseCheck`
(`phase_check_read`) record with `ReadOnly=true`, according to the operation.
`ValueRowsRead` counts every raw entry, including skipped values. `Began` and
`Ended` measure the pass, not a lock hold. Statements, changed-row/vector/chunk,
merge and compaction facts, `LockHold`, `Batch`, `VisibleCommit`, `SpacingEnd`,
`Committed` and early spacing facts are empty, zero or false. Neither operation writes anything,
acquires a lease or consumes spacing; its shared snapshot ends by rollback. The
observer sees a completed owner's record after its cursor closes while that
snapshot is still open. Records contain only numeric, time, boolean and
enumeration facts, with no owner, key or value text. `runTopicTx` rejects both
kinds, and testkit accepts their read-bound exception only with all read-only
facts intact; every write-record check remains strict. The separate guarded
phase-end write gains no exemption.

## 15. Batch spacing

The interval below is the production default. Tests may explicitly shorten
it through the [timing seam](../operator/serve.md#test-seams), following the
[test pacing rules](../guides/test-writing-topics.md#waits-holds-and-clocks).

A Topic or Cutover Purge batch changes nothing unless at least 150 ms
(`TopicBatchSpacing`) has passed since the previous one, in any process, ended.
Each batch records its end in the one batch-spacing record as its last write, just before commit. One record
serves every Topic owner and connector purge, so any one's batches can delay
another's by the spacing. See [§13](#13-the-row-budget) for purge accounting.

**Why.** The point is the gap. A writer waiting for the write lock, a message
query's query-log write included, must get a chance at it between Topic batches.
The busy handler re-polls a waiting writer after 1, 2, 5, 10, 15, 20, 25, 25, 25,
50 and 50 ms and then every 100 ms, so the gap, longer than the longest interval,
lets every waiting writer try for the lock at least once; which waiter gets it is
not determined. A store test pins this premise to the linked SQLite runtime and
bindings versions; a bump of either must re-verify the intervals first.

**Early attempts.** The runner begins the transaction, which takes the lock,
reads the spacing record and compares its recorded end with the transaction's
begin time. If the end is less than the spacing before it, the attempt is early:
it rolls back at once, having read only that record and changed nothing, is
recorded as an early attempt, waits until the spacing after that end, exactly, on
the store's clock with the lock released, and tries again. So, barring a clock
step, every batch that changed anything began at least the spacing after the
previous recorded end. An end is rounded up to the millisecond, so an end less
than a millisecond ahead of the begin is the round-up of the previous batch, not
a step, and is an ordinary early attempt.

**A clock step.** A recorded end a whole millisecond or more later than the
current time means the wall clock stepped back. The batch releases the lock,
waits the spacing once, then proceeds if the record still holds that end, without
waiting again, because the clock is still behind it; its own end replaces the
recorded one. A recorded end in the future therefore delays a batch by 150 ms
only. If another batch wrote a newer end meanwhile, the rules apply afresh.

**The batch kinds.** The closed set of transaction kinds, and which of them are
batches, is in `internal/store/topic_txrecord.go` (`TopicTxKind.IsBatch`). The
staged writes' lease, renewal, staging and publish transactions are batches,
as are serve's row clean-up (`cleanup_batch`), chunk deletion
(`chunk_deletion`), compaction (`compaction_batch`) and the expired-lease
sweep's one transaction per owner (§20).
A merge completes earlier physical moves with the `merge_completion` batch kind
(§23), under the same spacing rule. `WriteTopicEmbedOutcomes` uses the
`worker_write` batch kind (§10), with the same spacing. The guarded state-only
phase end uses the `phase_end` batch kind, also spaced (§10).
The vector passes' `vector_deletion_pass_batch` and `stale_pass_batch` kinds
use the same spacing ([Vector-pass store APIs](topics-embedding.md#vector-pass-store-apis)).
The Cutover Purge uses `connector_purge_batch` through that same runner,
without an outer transaction or a second spacing loop.

**Scope.** Single-transaction writes (visible commits that are not batches),
lease releases, embedding-state reconciliations, seeding and background
read-only selection and phase checks are not spaced
and never wait for spacing. The transaction runner
sends exactly the batch kinds through the spacing runner, so a batch kind cannot
run unspaced. Every time comes from the store's clock and every wait goes through
its sleep seam, which a test replaces beside the clock.

## 26. Performance targets

These design targets apply at seven distinct owner callers, each
holding 25,000 English values of at most 1 KiB across 100 Topics of 250 values
with two aliases per Topic, under default caps:

| Operation class | Target |
|-----------------|--------|
| Get, list, lexical search, add, remove, delete, alias add and alias remove | p95 at most 200 ms |
| Merge, semantic search and hybrid search | p95 at most 1 second |
| Each write operation's attributed Topic transaction holds | p95 at most 200 ms |
| Status, for each owner and admin | `topics` block present within its 500 ms probe deadline |

The status target concerns the block's probe, not whole-call latency. Read
calls contribute no Topic transaction holds.

Semantic and hybrid searches run within and across Topics in three conditions:
no cleanup outstanding exercises the across-Topic partition-only form; held
cleanup with obsolete vectors exercises the IN-set form; full-vector churn
followed by cleanup and compaction exercises reclaimed vector space.
Within-Topic searches use the IN-set form throughout. See
[KNN forms](topics-storage.md#vector-partitions-and-knn-forms),
[cleanup](topics-remove-cleanup.md#20-clean-up-and-the-expired-lease-sweep) and
[vector space](topics-remove-cleanup.md#vector-space). Every condition retains
the full live workload. Timed merges join disjoint 250-value Topics, so
duplicate collapse adds no physical deletion work; the
[merge rules](topics-keys-merge.md#23-merge-placement) and
[inline vector limit](topics-remove-cleanup.md#19-remove-delete-and-deferred-physical-work)
still govern physical work.

`test/acceptance/topics_perf_test.go` measures the p95 targets.
`topics_writelock_test.go` asserts the absolute 250 ms hold ceiling of
[§13](#13-the-row-budget) and the 150 ms [spacing](#15-batch-spacing) under the
full workload against a running serve with the real backend. The workload is in
the [testkit package comment](../../testkit/doc.go). These targets stay
unproven until an authorized release run records them.
