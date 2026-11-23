# Topics: staged writes and the owner lease

Part of the [Topics design](topics.md), which indexes every section.

## 9. Staged writes and the owner lease

A write too big for one transaction is staged. Staging keeps every
transaction inside the row budget and the write-lock hold, and keeps a
large write invisible until it is whole. The code is
[`internal/core/topics_staged.go`](../../internal/core/topics_staged.go) (the
flow and the renewal routine),
[`internal/store/topic_add.go`](../../internal/store/topic_add.go) (the steps)
and [`internal/store/topic_lease.go`](../../internal/store/topic_lease.go)
(the lease); their comments hold the code-level facts, and this section holds
the design. Add, remove, alias add and merge are the staged operations; their
operation-specific steps are below. Alias remove and delete are always one
transaction and never stage. All four run one shared flow (`runTopicStaged`):
the renewal routine, the check hook, the pause gate, the release on any exit
before the publish commits and the error mapping are written once, and a kind
supplies only its steps.

### The four steps

The steps are written for an add; a remove runs the same four, with its own
checks and staging.

1. **Lease.** The call takes its owner's write lease and records a stage.
2. **Checks.** Every database-dependent check (tiers 7 and 9) runs under the
   lease, on facts read in read snapshots, each within the read bounds. The
   checks are the same function the single-transaction add runs, so the
   verdict, text and position are identical.
3. **Staging.** The new values are written in spaced batches, each within the
   row budget, each renewing the lease. They carry the stage's id, so the
   shared liveness definition keeps them invisible, and a created Topic is
   written in state `staged`.
4. **Publish.** One small spaced transaction is the visible commit: it makes
   a created Topic live and applies the Topic's counts and the owner's usage
   from deltas recorded on the stage, without reading a value, and clears the
   lease.

No cap usage is reserved. The lease makes one owner's writes serial, so the
facts the checks read still hold at publish. Reads of the owner's Topics see
nothing of the stage until the publish commits, then all of it at once.

### When an add is staged

A permitted add runs staged when its single-transaction attempt rolls back
because its by-bytes reads would pass the read bound
(`store.ErrTopicMustStage`). Tier 5 and both public call limits have passed
before the choice. The caller cannot tell which route was taken: results,
outcomes, positions and errors, and their order, are identical.

The public bound is 500 supplied items before deduplication. It fits the
store's 500-distinct-value inline capacity (the row budget divided by two
rows per added value), so count alone never sends an accepted add to staging.
Read-bound checks can still require several snapshots, lease renewal and
staging of real new values under an existing Topic. Explicit bounded calls
used to populate a large Topic are independently atomic; they do not replace
this flow or provide atomicity across calls. Delete and merge are exempt from
the supplied-item limit.

A known limit: one value's hash bucket is read whole under the 1,000-entry read
bound, and the by-bytes lookup reads every row stored under the Topic with that
hash, live or not. A bucket passes the bound by deliberate 64-bit hash
collisions, or by more than 1,000 not-yet-cleaned rows of the same bytes, left
by abandoned stages or by a published stage's marks awaiting clean-up. That add
fails with `database unavailable`. Supporting it would mean reading the bucket
in pages across snapshots under the lease.

### The staged remove

A permitted remove runs staged, on the same lease and flow, when its
single-transaction attempt rolls back because its by-bytes lookups would
pass the read bound (`store.ErrTopicMustStage`, §19). The public supplied-item
limit is below the store's 1,000-distinct-value capacity (one marked value
costs one budgeted row), so count alone cannot select staging. Tier 5 and
both call limits have passed before the choice. As for an add, the caller cannot
tell which side fell where: results, outcomes and errors, and their order, are
identical. The code is `StagedTopicRemove` in
[`internal/store/topic_remove.go`](../../internal/store/topic_remove.go) and
`topicRemoveStaged` in `internal/core/topics_staged.go`, which shares the add's
renewal routine, pause seam and release.

1. **Lease.** The lease is taken as an add's is, with a remove stage, and
   waits as any write of the owner does. The take creates the owner's record,
   with its two indexes (§10), for an owner that has none, as a staged add's
   does; a single-transaction remove never creates one.
2. **Checks.** In read snapshots, each within the read bounds, the key is
   resolved to a live Topic and every distinct value is matched by exact bytes
   among its live values (the lookup the single-transaction remove and the
   staged add share, §14), which computes every outcome. A remove has no
   refusal. A key that resolves to nothing, or values that match nothing,
   stage and publish nothing: the lease is released at once and the
   single-transaction result returned.
3. **Staging.** The stage records negative deltas, the matched values' count
   and bytes for the Topic and the owner, and the matched values are marked
   removed, carrying the stage, in spaced batches of at most 1,000 marks
   (one budgeted row each), each renewing the lease. When the matches are
   every live value of the Topic nothing is marked, only the deltas are
   recorded: the publish deletes the Topic, which makes all its values not live.
4. **Publish.** One small spaced transaction confirms the lease, marks the
   stage published (which is what puts the marks in force, §11), applies the
   deltas to the Topic's counts and the owner's usage without reading a value,
   and clears the lease. If the Topic then has no live value it is retired as a
   delete retires one (§19), its rows deleted inline when they fit the limits
   there and otherwise left to clean-up, a read that meets the bound leaving
   them to clean-up too. Otherwise the matched rows are deleted inline when
   they fit the same limits ([Inline or deferred](topics-remove-cleanup.md#inline-or-deferred)) and else stay marked, for
   clean-up.

Until the publish, no read, count or check sees any of the marks. The same
holds for good if the stage is abandoned (below): a failure, a lost lease or
a caller that goes away leaves every value live and every count
and usage unchanged. Its marks stay, without effect, until clean-up clears
them (§20). A holder that lost its lease fails with `database unavailable`, as an
add does.

The known limit above applies to a remove too: a remove of a value whose own
bucket passes the read bound cannot be split by the staged check, and fails the
same way, with `database unavailable`, nothing changed and the lease released.

### The staged alias add

A permitted alias add runs staged, on the same lease and flow, when its
single-transaction attempt rolls back because its reads would pass a read
bound (`store.ErrTopicMustStage`; in practice the walk for the Topic's largest
live value passing 1,000 entries, §22). The public limit of 500 supplied
aliases is below the store's `TopicInlineAliasKeys` probe threshold; count
alone cannot select this route. Tier 5 and both call limits have passed
before the choice, and, as for an add, the caller
cannot tell which side fell where: results, outcomes, positions and errors, and
their order, are identical. The code is `StagedTopicAliasAdd` in
[`internal/store/topic_keys_staged.go`](../../internal/store/topic_keys_staged.go)
and `topicAliasAddStaged` in `internal/core/topics_staged.go`. Alias remove has
no staged form: it reads at most the Topic's key rows (§22).

An alias add **stages nothing**. It writes no key, value or Topic before its
publish, so there is no staging step and no stage content to abandon: the
steps are the lease, the checks and the publish.

1. **Lease.** The lease is taken with an alias-add stage and waits as any write
   of the owner does. The take creates the owner's record for an owner that has
   none, as a staged add's does, so even a call that finds nothing to add
   briefly holds the lease.
2. **Checks.** Under the lease, in read snapshots, each within the read bounds,
   the call's key is resolved to a live Topic and the Topic's key size and the
   owner's usage are read. The named distinct folded keys are classified (free,
   already a key of this Topic, or a key of another Topic of the owner) in
   snapshots of at most 1,000 folded forms each. When at least one alias is
   free, the Topic's largest live value is walked from the largest down,
   continued across snapshots (§14): each snapshot examines at most 1,000 index
   entries and the next resumes strictly after the last entry the previous one
   examined, so no snapshot passes the bound and no examined entry is read
   twice, and the answer is the one an unbounded walk would give. The verdicts
   (tiers 7, 8 and 9) come from the check function the single-transaction alias
   add runs, so the verdict, text and position are identical. A key that
   resolves to no live Topic, or an alias add that adds nothing, publishes
   nothing: the lease is released at once and the single-transaction result
   returned.
3. **Publish.** One small spaced transaction is the visible commit. It confirms
   the lease and the stage, marks the stage published, reads the Topic's key
   rows for the next place and the key document, appends the new key rows in
   call order, within the internal 1,000-key statement bound (a public call
   supplies at most 500 aliases; a Topic can accumulate 2,668 keys across
   calls, §22). Key rows are bookkeeping and do not count against the row
   budget (§13). It rewrites the key document, draws the key version and
   updates the owner's storage usage by the new keys' bytes (§22), and clears the
   lease. A reader sees none of the new keys until the publish commits, then all
   of them at once.

Abandonment (below) writes only bookkeeping: a failure, a lost lease
or a caller that goes away only marks the stage abandoned and clears the lease,
since nothing else was written, and clean-up deletes the finished stage record
(§20). A holder that lost its lease fails with `database unavailable`.

### The staged merge

A merge runs staged when its source has more than 1,000 live values
(`TopicInlineMergeValues`), when the source grows past that threshold before
the single-transaction commit, or when that attempt rolls back because a read
would pass a read bound (`store.ErrTopicMustStage`, §23). Exactly 1,000 source
values can therefore stage too: source rows and duplicate-probe entries share
one 1,000-entry allowance. The staged and single-transaction forms return the
same state results, keys, errors and error order. The code is
`StagedTopicMerge` in
[`internal/store/topic_merge.go`](../../internal/store/topic_merge.go) and
`topicMergeStaged` in `internal/core/topics_merge.go`, through the shared flow
above. The owner lease, renewal, hold, failure and release rules below apply.

1. **Lease and earlier moves.** The take records a merge stage naming both
   resolved Topics in the lease transaction. Under the renewed lease, the
   checks step re-resolves them and completes any outstanding move on either
   with spaced `merge_completion` batches before checking the merge bound
   (§23). Missing or same-Topic results release the lease without staging,
   publishing or checking the bound.
2. **Checks.** The shared merge-bound check reads both Topics' bounded key
   rows and their largest live values. The largest-value walks continue across
   bounded snapshots (§14). Source rows are read in source-position order in
   bounded snapshots. After each source snapshot closes, duplicate candidates
   are read through the hash index in separate bounded snapshots. Every snapshot
   reads at most 1,000 value entries, including non-live and byte-unequal
   candidates. A single collision bucket can continue across snapshots by
   value number. Only one source chunk's bytes are held at a time; the plan
   keeps value numbers and totals.
3. **Staging.** The stage records both Topics' count and byte deltas and the
   owner's usage deltas, even when nothing collapses. Collapsed source values
   receive marks carrying the stage in spaced batches of at most 1,000 rows,
   each confirming and renewing the lease. No value moves and no key changes
   here. The marks have no effect until publish (§11).
4. **Publish.** One spaced transaction confirms the lease and staging state
   and verifies that neither Topic has an outstanding move. It publishes the
   stage and applies its recorded deltas without reading values for usage.
   The same helper as the single-transaction merge reserves positions, moves
   keys, rewrites key documents, draws the survivor's key version and detaches
   finished stages' obsolete source references. The moved-key count comes
   from the bounded source key rows. This helper also makes the physical inline
   decision of §23: move and purge everything when the row and vector limits
   fit and no source row must be retained for an in-flight stage; otherwise
   leave the source merged with its offset for deferred completion. Thus a
   read-bound fallback can still publish inline. The transaction clears the
   lease, and all placement, marks, keys, counts and usage become visible at
   once.

Abandoning a merge stage leaves its collapse marks without effect: both Topics,
their values, keys and usage retain their visible state. Earlier physical move
completion changes no visible state (§23). The abandoned marks remain stored
without effect.

### The owner lease

The owner record holds at most one lease holder, its stage and the expiry of
the holder's claim. Leases are per owner: each lease lookup applies one owner's
internal number. A write waits only for owners whose values it changes; the
mixed embedding-outcome batch can affect several owners (§10).

- **Period and renewal.** A lease lasts 30 seconds after its last renewal.
  The holder renews at least every third of the period, from its own
  goroutine started when the lease is taken until just before the publish, so
  the lease survives a long checks step and any hold before publish; every
  staging batch renews it as well. The routine recovers its own panics; a panic
  or a failed renewal fails the call. It is stopped, and waited for, before the
  publish, so it cannot renew a lease the publish cleared.
- **Confirmation.** Each holder transaction first confirms that the lease is
  still its own and unexpired and that its stage is still staging. A holder
  that finds otherwise has lost its lease and fails with `database unavailable`
  (tier 2), with nothing it staged visible.
- **Waiting.** Every Topic write of an owner checks the owner's lease inside
  its own transaction. When another stage holds an unexpired lease the write
  rolls back having changed nothing, and then waits holding no transaction: it
  re-reads the lease in a read snapshot every 100 ms and runs again once the
  lease is free or expired. There is no time limit; only the call's context
  ends the wait, with nothing written. Reads never take part and never wait,
  and a write affecting only other owners never waits for this lease. The wait
  follows the store's clock and sleep, so an in-process test drives it with a
  fake clock.
- **Abandonment.** A write that finds an expired lease resolves it before
  proceeding. An ordinary owner write abandons it in its own
  transaction and proceeds. A mixed embedding-outcome batch rolls back,
  resolves one owner's lease in a separate spaced transaction, then retries
  the whole batch with its guards and leases rechecked
  ([Conditional outcomes and replacement](topics-embedding.md#background-embedding-store-apis)).
  Abandonment records the stage abandoned, deletes a created
  staged Topic's key rows (so its key is free) and records that Topic deleted,
  and clears the lease. An add stage's value rows stay but never become live
  or enter ordinary Topic counts; they are also finished for
  [semantic Catch-Up](semantic-search.md#semantic-catch-up). A remove or merge
  stage's marks stay too, and are not in force (§11): its values remain live.
  An alias add stage left
  nothing behind. No write depends on a sweep to find an
  expired lease; serve's [expired-lease sweep](topics-remove-cleanup.md#the-expired-lease-sweep)
  abandons the ones no write meets.
- **Release.** A refusal, a failure, or a caller that goes away abandons the
  stage the same way and releases the lease at once, on a short context
  detached from the call's own. "The caller goes away" is the call's context
  being cancelled: an MCP call cancelled, a session closed, serve shutting
  down, or the call's HTTP request ending before its result is written
  ([The request-end tie](topics-bindings.md#the-request-end-tie)). A killed one-shot CLI process is not seen; its lease
  expires instead.
- **Crash.** A crash before the publish leaves nothing visible, and the lease
  holds the owner's writes until it expires, about 30 seconds after the last
  renewal; then the owner's next write abandons it, or serve's sweep does first
  (§20). A crash after the publish
  leaves everything visible.

### The clock

Expiry times are wall-clock milliseconds on the store's clock, comparable
across processes: whichever process looks judges the lease. A lease is expired
when its expiry is at or before now, or more than two lease periods after now.
The second rule is for a clock stepped back: a holder that recorded its expiry
on a clock later set back would otherwise hold the lease for as long as the
step, so an expiry further ahead than any renewal could have set it counts as
expired. A clock stepped forward can only fail a holder (its lease reads as
expired and the owner's next write abandons it), and the old holder's next
transaction then finds its lease gone.

### Test seams

`RECALL_TOPIC_LEASE_TTL_MS` replaces the lease period and renewal interval,
and `RECALL_TOPIC_PAUSE_BEFORE_PUBLISH` holds a staged write before its publish;
their rules are in `internal/store/topic_lease.go` and
`internal/core/topics_staged.go` ([Test seams](../operator/serve.md#test-seams)).
