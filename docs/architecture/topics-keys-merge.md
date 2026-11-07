# Topics: keys, aliases and merge

Part of the [Topics design](topics.md), which indexes every section. Keys, aliases and key versions, and merge placement.

## 22. Keys, aliases and key versions

A Topic has one or more keys, and any of them addresses it in every operation. Alias
add gives a Topic more keys and alias remove takes them away. The code is
`internal/core/topics_alias.go` and the store's `topic_keys.go`, the one home of
every key-row write, key-document write and key version: the single-transaction
add, the staged add's publish, the staged alias add's publish, the merge, the Topic deletion and an abandoned stage's
delete of its staged Topics' keys (`deleteStagedTopicKeys`) all write keys
through its helpers, so key order, the document format and the version rule each
have one spelling. (The staged-write code of §9 calls those helpers; it holds no
key SQL of its own.) The key pipeline (§12) decides what a key is;
this section is what a Topic does with several.

### Key order and the display key

A Topic's keys are its key rows in ascending place. The key at place 0 is the
display key, the one reads show first. A Topic's first key takes place 0, and an
alias add appends its new keys at the Topic's highest place plus 1, plus 2 and so
on, in call order, each in the written form of its first occurrence in the call.
An alias that is already a key of the Topic in any casing is not added again, and
a repeat of a new alias within one call is added once.

Removing a key deletes its row, and when the display key is among those removed
the remaining key with the lowest place is set to place 0 (one row, place 0
being free), so the oldest remaining key becomes the display key. Places may have
gaps and nothing renumbers a key, so no statement meets a transient UNIQUE
(Topic, place) failure. The last key of a Topic cannot be removed: an alias remove
that would leave none changes nothing and is refused at tier 8 (§3); delete the
Topic instead.

### Key bytes and key size

The owner's storage usage counts every live Topic's key bytes, the written forms'
bytes with no separators, so adding an alias raises it by exactly the alias's
bytes and removing one lowers it by exactly that. The key size, which the
embedding bound reads, adds one separator byte per key after the first.
Key rows are bookkeeping and do not count against the row budget (§13).

### Embedding text

`core.TopicEmbeddingText` builds the embedding input from each key's exact
written bytes in key order, each followed by U+000A, then one extra U+000A,
then the exact value bytes. Keys exclude Cc characters (§12), so a line feed
cannot be part of a key and the key block's end is unambiguous. The builder
does no trimming, normalization or validation. Its input contains no owner,
so identical keys and value produce byte-identical text across owners.

Key size already counts the separators between keys. The final key's line
feed and the extra line feed use two of the 64 overhead bytes; the remaining
62 cover the embedder's special tokens. Text size is therefore value bytes
plus key size plus two, at most B − 62 = 7,938 bytes
(`core.TopicMaxEmbeddingTextBytes`) for a value within the embedding bound.
Every producer of Topic embedding inputs uses this one builder. Tests that
require a specific vector state seed through `store.TestOnlySeedTopicVectors`;
served drain proofs use actual worker vectors. An add never embeds a value.

### The key document

A Topic's one row in its owner's key index holds its keys' written forms in key
order, joined by a line feed (§10). Every key change rewrites that row whole from
the Topic's key rows as they stand after the change, in the same visible commit
as the key rows, so it never drifts from them. Lexical search (§21) therefore
matches a new alias the moment the call returns and stops matching a removed key
at once, and a key change rewrites one index row whatever the Topic's size.

### Key versions

Every Topic has a key version drawn from the one key-version counter: at its
creation, and again in every visible commit that changes its keys (an alias add
of at least one new key, an alias remove of at least one key, or a merge). A unique index
over live Topics' versions means each change takes a fresh value. A call that
changes no key (every alias already a key, no named key a key of the Topic)
changes neither the version nor the document, and checks no cap. The version is
stored with the keys and used by awaiting selection, status and the
[conditional outcome guards](topics-embedding.md#background-embedding-store-apis).

### Key changes and re-embedding

An alias add with a new key, an alias remove that removes a key, or a merge
changes the effective Topic's key version. Every live value of that Topic
(the into-Topic for a merge) is re-embedded in the background, never during the
call. Values with current-model vectors at older versions are awaiting; they
retain their previous semantic ranks until [atomic replacement](topics-embedding.md#background-embedding-store-apis),
with no searchability gap.

Successive changes before processing coalesce into one embedding per value
from the final ordered keys. If keys change while an embedding is in flight,
its stale outcome is discarded and selection takes the latest version again.
The [three conditional outcome guards](topics-embedding.md#background-embedding-store-apis) prevent
an older-keys vector landing after a newer one, and prevent a removed value or
deleted Topic from reappearing. Calls that change no key create no such work.
Upgrade suspension and the two incoming-vector cases are in
[The derived backlog](topics-storage.md#the-derived-backlog).

### The alias-add bound

An alias add is refused at tier 7 when the Topic's largest live value, plus the
key size the Topic would have after the call, plus the 64-byte overhead, is over
B (8,000 bytes; `TopicEmbeddingBound` and `TopicEmbeddingOverhead`). This is the
bound that already limits an add: a Topic's key block is embedded with each of
its values, so the keys and the largest value must fit together. It can refuse within every configured cap. The bound is
checked once, only when at least one alias is free, and the per-key size cap is
checked on each new alias by position first.

An alias that is already a key of another of the owner's Topics, in any casing, is
refused at tier 8 at the lowest such position, with advice to merge the two
Topics. Such an alias is left out of the bound and of the per-key cap, so the
call reports the conflict, not a size problem the call would never have reached.
An alias that is already a key of this Topic is not new and is left out too. The
storage cap (tier 9) counts only the bytes the call newly writes.

All of this is decided in the visible commit, on facts the store reads there, so
a concurrent write cannot slip between the check and the write. The key
conflict is also backstopped by the unique `(owner, folded)` index: a conflict
that raced past the check fails the commit, nothing is visible and the caller
sees the database-unavailable error (tier 2).

### Validating an alias past the per-call limit

Alias add and remove share the raw-byte and supplied-item bounds
(`TopicPerCallLimit` and `TopicPerCallItemLimit`). The tier-5 verdict of every
item is reported at its position before either limit, so an item beyond
either bound is judged although its bytes were not kept. The
`internal/topickey` package's streaming `Validator` gives that verdict: fed an
item in chunks split anywhere, it reports the same first rule as `Parse` does for
the concatenated bytes, in constant memory, because both classify each character
through one function. It produces no written or folded form.

### The read bounds

- **A Topic's keys.** A Topic holds at most 2,668 keys, so reading its key rows
  reads at most 2,668 rows. Alias add and alias remove each read one Topic's; a
  conflicting alias's Topic is found by the folded-form lookup below and none of
  its keys is read. The figure follows from B: a Topic holds at least one value of
  at least 1 byte, so its key size is at most 8,000 - 64 - 1 = 7,935 bytes. The
  cheapest keys are the 68 distinct one-byte folded keys (the 94 ASCII graphic
  characters, the 26 uppercase letters folding onto the lowercase), at 2 bytes
  each with their separators, then two-byte keys at 3 bytes each: 68 one-byte keys
  and 2,600 two-byte keys total 7,935 bytes, 2,668 keys.
- **Named keys.** An alias add looks up the owner's keys of at most 1,000 distinct
  folded forms (`TopicInlineAliasKeys`) in one statement of at most 1,000 probes of
  the unique `(owner, folded)` index. This internal threshold exceeds the
  public supplied-item limit; larger lists are refused before store routing.
- **The largest live value.** The bound needs the Topic's largest live value, read
  from the length index of the Topic's values from the largest down, skipping
  entries that are no longer live (the shared liveness definition, §11) and
  stopping at the first live one. Every entry read counts toward §14's 1,000-entry
  bound. An alias add whose lookup would pass it changes nothing and takes the
  staged path.
- **Alias remove.** It compares its named keys with the Topic's key rows in
  memory, so it reads no more than the key rows and never stages. Its supplied
  aliases still obey both public call limits.

The staged path of a permitted alias add is one routing point in core,
reached by the largest-live-value read bound: it runs the shared staged flow
([The staged alias add](topics-staged-writes.md#the-staged-alias-add)).
There the named keys are classified in read snapshots of at most 1,000 folded
forms each and the largest-live-value walk is continued across snapshots
([The continued walk](topics-bounds.md#14-the-read-bounds-and-the-hash-index)), so every snapshot stays within the same bounds and the
result is identical to the single commit's.

### Waiting and visibility

A changing operation ends in one visible commit (an alias add that stages, §9,
ends in its publish), each through the owner's write-lease retry like every Topic write,
so while another write of the owner holds the lease they wait for it. Neither
creates a Topic: a missing addressing key gives per-input `not_set` for both
alias operations and no key or Topic is written. Alias add's result means the
addition was not achieved; alias remove leaves keys of other Topics untouched.
A single-transaction alias add or remove never creates an owner record; a staged alias add's lease take creates an empty one for
an owner with none, as any staged write's does (§9).

## 23. Merge placement

Merge joins two different live Topics of one owner in one visible commit.
The core forms are `TopicMerge` and `TopicMergeStateDir`
(`internal/core/topics_merge.go`); store resolution, the commit and physical
completion are in `internal/store/topic_merge.go`. The CLI and MCP bindings
(§7, §8) call these core forms. A merge outside the single-transaction limits runs through the
shared staged-write flow ([The staged merge](topics-staged-writes.md#the-staged-merge)), with identical visible results.

Collapse and physical completion maintain the
[awaiting-purge count](topics-storage.md#the-awaiting-purge-count) through the shared deletion primitive.

### Positions, collapse and keys

The into-Topic keeps its values and their positions. The source's other live
values follow in source order. The commit takes the into-Topic's position
counter as the merge offset, then advances that counter by the source's entire
counter, including gaps. Each retained source position plus the offset is
therefore distinct from every target position and from later appends. A
physical move merely writes that reserved position; §11 defines what reads see
while it is outstanding.

Byte-identical source values collapse into the into-Topic's copies, which keep
their positions. Collapse marks with no stage take effect in the visible
commit; a staged merge's marks take effect with its publish (§9, §11).
The into-Topic's counts gain only the non-collapsed source values and
bytes; the owner's Topic count drops by one, and its value and byte usage drop
by exactly the collapsed values' count and bytes. Key bytes stay in usage
because all source keys survive.

The source's keys follow the into-Topic's keys in their existing order, and
the into-Topic keeps its display key. The key helpers (§22) move the keys,
rewrite the survivor's key document, delete the source's document and give the
survivor a fresh key version in the same commit. At most two key-index rows
change, regardless of value count: keeping one key document per Topic avoids
rewriting a copy of the keys on every value. Lexical matching joins even a
still-stored source value to the survivor's key document and visible position.

### Inline or deferred placement

The commit counts the physical rows before changing any. A moved live value
costs one value-row update; every collapsed or already-final non-live value
costs its value row, value-index row and all possible model vectors, counted
by the purge primitive (§19). It moves and purges inline exactly when the
total is at most 1,000 rows and at most 64 possible deleted vectors, and no
source row must be retained for an in-flight stage. Otherwise it performs none
of that physical work: it marks the collapsed values and records the source
as merged into the survivor with the offset. The row and vector limits are
those of §13 and §19; all reads must also fit the bounds below.

After a complete inline move the source record is deleted in the visible
commit. A deferred source record remains merged until the batch moving or
purging its last stored row deletes it. Finished stages' obsolete source-Topic
references are detached in the merge commit so they cannot block retirement;
their states and the values' stage references and marks keep their meaning.
Completing an already-empty source retires its record too, before its target
can merge away and leave a foreign-key reference behind.

Physical movement preserves the value number, value-index row, vectors and
embedding facts. Reads and usage see the merged result at once on either path;
the usual lexical-statistics exception for non-live index rows still applies
(§11, §21). The get and list keysets use visible placement (§17), both the
by-bytes and largest-live-value lookups include outstanding sources (§14), and
status applies the shared liveness rule (§18).

### One level deep

A merge joining two distinct live Topics never commits while an earlier move
into or out of either Topic remains. Core completes earlier moves first with spaced
`merge_completion` batches, re-resolving until the commit can proceed, and the
store checks again inside the commit. Reads follow at most one redirect;
unbounded merge chains never enter a read path. A staged merge repeats the
completion under its renewed lease before its checks (§9), and publish verifies
that no move remains. When both keys already identify the same live survivor,
`merged` confirms that state without completing earlier physical moves or
changing visible state; `not_found` also completes no move. This confirmation
works while a deferred source relationship remains and after either inline
retirement or deferred cleanup. Resolution uses the supplied keys' current
owner-scoped targets; missing or reassigned keys cannot receive success from
stale merge metadata. A bound refusal can follow earlier physical completion,
which changes no visible values, keys or usage.

Foreground completion and serve's clean-up use the same `RunTopicMergeBatch`,
so either can finish eligible work the other started. Each batch moves live
rows and purges final non-live rows within the 1,000-row budget and 250-vector
cap, with the 150 ms spacing of §15. A live
row carrying an in-flight stage's removal or collapse mark moves with that
mark intact during foreground `merge_completion`; a non-live row with any
in-flight stage reference or mark is retained. Background `cleanup_batch`
additionally leaves every value with a staging-stage reference or mark in
place, live or not, and protects stages referenced by a lease even if their
state is anomalously finished ([§20](topics-remove-cleanup.md#the-kinds)). Both modes preserve the
marks and embedding facts of moved values, never write a stage or lease and
never wait for a write lease. Thus moving a row changes neither a staged
write's outcome nor its marks. The single-transaction merge and the staged
merge's lease take use the normal owner-lease retry (§9).

### The merge bound

For two different existing Topics, the largest live value of either Topic,
plus the combined key size (including the separator between their key blocks),
plus the 64-byte overhead must fit B, 8,000 bytes ([The alias-add bound](#the-alias-add-bound)).
Every surviving value will share the combined key block, so the largest value
from either side is the required check. The check runs in the single-transaction
visible commit, or in bounded read snapshots under the staged merge's lease;
missing keys and two keys of the same Topic check no bound because they change
no key block. Merge never checks a Topic, value or storage cap, or a key/value
size cap, so lowered caps cannot prevent it. A refusal changes no visible state.

### Single-transaction read bounds

- The source has at most 1,000 live values (`TopicInlineMergeValues`), read
  first from its counter and checked again inside the visible commit. A larger
  count cannot take this path.
- Source value rows, including non-live rows still stored there, and every
  hash-index entry read by the collapse by-bytes probes share one 1,000-entry
  counter. Hash collisions and non-live probe candidates count too (§14).
  Separate source and probe allowances would violate the bound. With no model,
  500 fully duplicated source values use the entire read allowance; 501 need
  staging even though the live-source threshold alone would allow them.
- Two largest-live-value lookups use the length index, one for each Topic,
  with a separate allowance of at most 1,000 entries per lookup. Each lookup
  spans that Topic's outstanding stored sources with one shared counter.
- Key reads cover the two Topics' key rows, each bounded by the 2,668-key
  maximum in §22; neither reads the owner's key set.

Passing any read bound rolls back the attempted commit and routes the merge
through the staged flow (§9). The visible count re-check can give the same
signal. In that flow every source scan, duplicate-probe scan and largest-value
walk stays bounded per snapshot; no snapshot gets a second source/probe
allowance. None of these limits relaxes the write budget or the inline decision.
