# Topics

A Topic is a named list of text values that one bot keeps in recall.
Topics are a store separate from messages: they live in their own
tables in `recall.db` (migration
[`015_topics.sql`](../../internal/store/migrations/015_topics.sql),
whose header documents the schema), never in the message tables, and
ordinary message reads, writes and workers leave them untouched. The message
upgrade flip writes only their embedding-state singleton (§10). Every
Topic belongs to exactly one owner, the accepted caller identity that
keeps it, and admin owns none. Topics are unrelated to the
`topic_summary` field of message search results, which is a chunk's
summary ([ingester.md](ingester.md)).

This document is the index of the Topic design: each numbered section states
its core rule and links the file that holds its detail. Section numbers are
stable, because code comments cite them. The caller contract is in
[topic-overview.md](../reference/topic-overview.md) and the files it maps, and
the operator side in [`topics.yaml`](../operator/topics-config.md). Each code
file's header comment states its part of this design at code level.

| File | Sections |
|---|---|
| [topics-callers.md](topics-callers.md) | 1 to 4: caller identity, admin targeting, errors, what a call never consults |
| [topics-bindings.md](topics-bindings.md) | 5 to 8 and 24: usage, descriptions, the CLI and MCP bindings, query logging |
| [topics-staged-writes.md](topics-staged-writes.md) | 9: staged writes and the owner lease |
| [topics-storage.md](topics-storage.md) | 10 and 11: storage, isolation and liveness |
| [topics-embedding.md](topics-embedding.md) | 10, continued: background embedding |
| [topics-bounds.md](topics-bounds.md) | 12 to 15 and 26: key pipeline, row budget, read bounds, batch spacing, performance targets |
| [topics-reads.md](topics-reads.md) | 17 and 18: reads, cursors and status |
| [topics-remove-cleanup.md](topics-remove-cleanup.md) | 19 and 20: remove, delete, deferred work and clean-up |
| [topics-search.md](topics-search.md) | 21 and 25: lexical, semantic and hybrid search |
| [topics-keys-merge.md](topics-keys-merge.md) | 22 and 23: keys, aliases, key versions and merge |
| [topics-embedder-gate.md](topics-embedder-gate.md) | The embedder gate |

## 1. Caller identity

One Topic caller classification in core (`Deployment.ClassifyTopicCaller`,
`Deployment.ClassifyTopicCallerStateDir`) decides every Topic call: admin, an
accepted owner, or the one caller-identity refusal. It reuses personas' admin
compare and acceptance rule unchanged and never reads grants, denies,
memberships or `enforce`: Topics are scoped by owner, not message visibility.
Open mode refuses every caller. Detail:
[Caller identity](topics-callers.md#1-caller-identity).

## 2. Admin targeting

Admin owns no Topics and acts on exactly one owner named by `owner`. Targeting
is two steps: `TopicCaller.Target` (tiers 3 and 4) right after classification,
then `PendingTopicTarget.CheckOwner` (tier 5) at `owner`'s documented parameter
position, so no operation acts on an unchecked owner. Detail:
[Admin targeting](topics-callers.md#2-admin-targeting).

## 3. Errors and tiers

A refused call reports exactly one error, the one of the earliest tier that
applies, of nine tiers and one terminal tier-less search refusal. Every text
from tier 2 down is a constant in `internal/core/topics_errors.go`, identical
on both surfaces. Detail:
[Errors and tiers](topics-callers.md#3-errors-and-tiers).

## 4. What a Topic call never consults

Topic calls never pass the message availability gate, the ingest gate or the
embedder gate, and take their own option type. Of the availability signals,
only the database probe and, for enabled semantic and hybrid search, the
embedder probe can refuse one. Detail:
[What a Topic call never consults](topics-callers.md#4-what-a-topic-call-never-consults).

## 5. Usage

Usage reads one owner's counters beside the `topics.yaml` limits, in one
read-only snapshot, through the owner's unique index; it never recomputes from
Topics and never creates the owner record. Detail:
[Usage](topics-bindings.md#5-usage).

## 6. Descriptions

One description per operation, in `internal/core/topics_describe.go`, is both
the MCP tool description and the CLI long help, so the surfaces cannot drift.
Write results describe state at the attempt's atomic completion. Detail:
[Descriptions](topics-bindings.md#6-descriptions).

## 7. The CLI binding

`recall topic` parses, calls core's state-directory forms and renders; every
rule from tier 2 down is core's. A one-shot call runs a fixed step order and
reads `topics.yaml` and the admin secret on every call. Detail:
[The CLI binding](topics-bindings.md#7-the-cli-binding).

## 8. The MCP binding

The MCP binding decodes string arguments raw, without repair, for parity with
the CLI, checks a types-only schema with fixed texts, and ties the six write
tools to their HTTP request. Detail:
[The MCP binding](topics-bindings.md#8-the-mcp-binding).

## 9. Staged writes and the owner lease

A write too big for one transaction (add, remove, alias add, merge) is staged
under its owner's write lease: lease, checks, staging in spaced batches, then
one small publish that makes it visible at once. The caller cannot tell which
route ran. A lease lasts 30 seconds after its last renewal. Detail:
[Staged writes and the owner lease](topics-staged-writes.md#9-staged-writes-and-the-owner-lease).

## 10. Storage and isolation

Topic data lives in its own tables, with two lexical indexes per owner.
Caller-facing Topic operations scope each statement by the owner's internal
number, except admin's two cross-owner reads. Detail:
[Storage and isolation](topics-storage.md#10-storage-and-isolation) and
[background embedding](topics-embedding.md).

### The current Topic model

The `topic_embedding_state` singleton records the current Topic model, its
phase and its model list. With semantic search on and an embedder resolved,
serve reconciles it at start; the flip's conditional phase start is the
upgrade engine's only write to it; the phase end and the vector passes update
its phase and pass progress. Detail:
[The current Topic model](topics-storage.md#the-current-topic-model).

### Vector-pass store APIs

Two durable background passes delete listed-model and stale vectors in bounded,
spaced batches, advancing durable progress in the singleton. Detail:
[Vector-pass store APIs](topics-embedding.md#vector-pass-store-apis).

## 11. Liveness

Ordinary Topic reads, counts and checks use the liveness rule in
`internal/store/topic_live.go`. A stage changes their visible data only at
publication. [Semantic Catch-Up](semantic-search.md#semantic-catch-up) uses
the shared purge rule for completion. Detail: [Liveness](topics-storage.md#11-liveness).

## 12. The key pipeline and the Unicode freeze

`internal/topickey` is the one implementation of trim, validate and fold
(NFC, then full case folding), with every Unicode source pinned to 15.0.0.
Stored folded keys are never recomputed. Detail:
[The key pipeline](topics-bounds.md#12-the-key-pipeline-and-the-unicode-freeze).

## 13. The row budget

Every Topic transaction changes at most 1,000 budgeted rows and deletes at most
250 vectors, enforced by the transaction wrapper as a backstop, to keep the
write-lock hold within 250 ms. Each wrapped write transaction yields one
record that tests prove limits from, except a successful reconciliation that
writes nothing, which yields none. Detail:
[The row budget](topics-bounds.md#13-the-row-budget).

## 14. The read bounds and the hash index

A Topic write transaction or ordinary read snapshot reads at most 1,000 value
rows; by-bytes lookups go through a 64-bit hash and compare bytes. Search and
status figures have their own rules; owner-scoped background read-only checks
are the one approved exception for background work. Detail:
[The read bounds](topics-bounds.md#14-the-read-bounds-and-the-hash-index).

## 15. Batch spacing

A Topic batch transaction changes nothing unless 150 ms has passed since the
previous one ended, in any process, so waiting writers get the lock between
batches. Detail: [Batch spacing](topics-bounds.md#15-batch-spacing).

## 16. How it is verified

The tests are the source of truth: see the Topic tests in `internal/core`,
`internal/store`, `internal/worker`, `cmd/recall`, `internal/mcp`,
`test/acceptance` and `testkit/` (whose package comment maps the fixtures).

## 17. Reads and Topic cursors

get, list, owners and search page strictly after a position, never by offset,
each page in one read-only snapshot. A Topic cursor is bound to the caller it was answered for and carries
only the caller's own data; every unusable cursor gets one text. Detail:
[Reads and Topic cursors](topics-reads.md#17-reads-and-topic-cursors).

## 18. Status figures

Status's `topics` block follows the Topic classification: an owner gets its own
figures, admin gets totals. It is counted from covering indexes within the
probe deadline and omitted, never partial, on failure. Detail:
[Status figures](topics-reads.md#18-status-figures).

## 19. Remove, delete and deferred physical work

A visible commit changes what callers see at once; it deletes rows inline only
within the row budget, 64 vectors and the read bounds, and otherwise leaves
them for clean-up. Results never depend on which happened. Detail:
[Remove, delete and deferred physical work](topics-remove-cleanup.md#19-remove-delete-and-deferred-physical-work).

## 20. Clean-up and the expired-lease sweep

Serve's one Topic worker reclaims rows and vector space in spaced, idempotent
batches that preserve visible Topic data, and sweeps expired leases. Its
batches are held during a message upgrade, while the sweep keeps running;
the one-shot CLI runs neither. Detail:
[Clean-up and the expired-lease sweep](topics-remove-cleanup.md#20-clean-up-and-the-expired-lease-sweep).

### Vector space

Clean-up deletes all-invalid older vec0 chunks and compacts sparse partitions,
never deleting a partition's newest chunk. Detail:
[Vector space](topics-remove-cleanup.md#vector-space).

## 21. Lexical matching and scoring

A value's lexical document is its own index row plus its Topic's one key
document; the score is the sum of their negated `bm25()`. Each owner has its own
indexes, so one owner never shifts another's scores. Detail:
[Lexical matching and scoring](topics-search.md#21-lexical-matching-and-scoring).

## 22. Keys, aliases and key versions

A Topic has one or more keys; `topic_keys.go` is the one home of every key-row
write, key document and key version. Every key change draws a fresh key version
and re-embeds the Topic's values in the background. Detail:
[Keys, aliases and key versions](topics-keys-merge.md#22-keys-aliases-and-key-versions).

## 23. Merge placement

Merge joins two live Topics in one visible commit, placing source values after
the into-Topic's by an offset. Physical moves happen inline within the limits
or later, and placement is one level deep. Detail:
[Merge placement](topics-keys-merge.md#23-merge-placement).

## 24. Query logging

Every operation routes through `runTopicCall`, which classifies once and logs
the final outcome as one atomic row pair; logging never changes a result and
never creates a database only to log. Detail:
[Query logging](topics-bindings.md#24-query-logging).

## 25. Internal semantic and hybrid search

Semantic search ranks owner-partitioned KNN candidates by vector distance;
hybrid fuses it with the any-word lexical leg. After earlier-tier checks, both
refuse at tier 6 while [semantic search is off](semantic-search.md#semantic-search-switch),
or when on and the embedder is unavailable. They never fall back. Detail:
[Internal semantic and hybrid search](topics-search.md#25-internal-semantic-and-hybrid-search).

## 26. Performance targets

At seven owners of 25,000 values each: p95 at most 200 ms for ordinary
operations and 1 second for merge and semantic and hybrid search, with status's
block within its 500 ms probe deadline. Detail:
[Performance targets](topics-bounds.md#26-performance-targets).

## The embedder gate

Serve has exactly one gate, shared by every embedding producer, which
interleaves Topic-side batches with message batches so a message batch waits
behind at most one Topic-side batch. Detail:
[The embedder gate](topics-embedder-gate.md#the-embedder-gate).
