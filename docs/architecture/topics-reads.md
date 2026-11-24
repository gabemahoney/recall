# Topics: reads, cursors and status

Part of the [Topics design](topics.md), which indexes every section. The Topic reads and their cursors, and the status figures.

## 17. Reads and Topic cursors

get, list and owners are the Topic reads, and search pages the same way (§21); the caller contract (parameters,
result shapes, refusal texts) is in [topic-reads.md](../reference/topic-reads.md),
with cursors in [pagination.md](../reference/pagination.md), and is not
restated here. Their code is `internal/core/topics_read.go`, the
page reads in `internal/store/topic_read.go` and the cursor codecs in
`internal/core/cursor.go`; each file's header states its part at code level.

### The binding

Topic cursors are the one place the cursor codec carries caller identity;
every other operation's payload still carries none
([read-path-visibility.md](read-path-visibility.md) §11 is about the message
cursors and is unchanged). A Topic cursor is bound to the caller the call was
answered for: an owner's cursor holds that owner's identity; an admin's holds
a fixed admin marker, which is a flag and never the admin secret or any
declaration text, and on get and list the target owner admin named. An owners
cursor holds the marker and no target, because owners is admin only and has no
target. The tags are `topic_get`, `topic_list`, `topic_owners` and `topic_search`, each with
its own decode entry point, and a decoder refuses every other operation's
token.

A presented cursor is usable only when its binding fits the presenter: an
owner continues only a cursor bound to its own identity (compared bytewise),
admin only one that carries the marker. A cursor never widens or changes who
the call acts for. The acting owner of a chain is the one its binding names,
and owner scoping is applied again on every page, from the classified caller
or admin's target, never from the position.

### What a payload holds

A payload holds the binding, the resolved `k` and `max_total`, the delivered
count and one position, and the position is the caller's own data: the
owner-local Topic number and last value position (get), the last folded display
key (list), the last owner identity (owners), and for search the last result's
place in its order: the score as the exact bits of the floating-point value, the
folded display key and the position. A search payload also holds its frozen mode
and text, the caller's own query, and its scope: all Topics, or the one Topic's
owner-local number. It never holds an internal row
ID, value number, internal owner number, key version, stage, phase number, global
counter or request ID. So a token read or altered on its way reveals only what its bearer
already holds, and a position is meaningful only inside the owner it is bound
to.

### One invalid-cursor text

Every unusable cursor gets one text, byte for byte, on both surfaces: an empty
or malformed token, a wrong version, an inconsistent payload (a `k` or budget out
of range, a delivered count past the budget, a binding that does not fit its
operation), another operation's tag, another bot's cursor, and a bot-issued or
malformed cursor presented by admin. The text names no cause and holds no part
of the token, so the refusal of a cursor cannot tell its presenter whether
another owner exists, holds Topics or issued it. Admin presenting a bot's cursor
gets this text and never the missing-owner refusal; a cursor, an empty one
included, stands in for the target.

The one exception is tier 4. A non-admin presenting a well-formed cursor that
carries the admin marker, of any Topic tag, gets `admin caller required`, as it
would for supplying `owner`: the marker says the cursor was issued to admin, and
the refusal says what the call lacks, not who issued it. A malformed token is
not recognized as admin-marked, so it gets the invalid-cursor text. The check
runs before cursor exclusivity, so fresh parameters beside such a cursor do not
change it.

### Keysets

Each read pages strictly after a position, never by offset, so a chain neither
repeats nor skips what is present throughout it. Each uses an index the schema
already holds (the plan tests pin them):

- get follows the Topic by its owner-local number, then its values by position.
  Display key and aliases are re-read on every page, as they stand at that page,
  and a Topic no longer live reads as not found. Values are ordered by the
  caller-visible positions of §11, including merged-in rows: each stored source
  seeks by its stored position before its offset is added, then the short
  streams are combined in visible order. A cursor for the from-Topic is not
  redirected after that Topic merges away; its old Topic number is no longer live.
- list follows the folded display key, bytewise, which is code-point order. A
  Topic deleted and re-created under the same folded display key keeps its place
  in a chain.
- search follows its result order, the score descending, then the folded display
  key and the position. It uses no keyset index: every page re-ranks the
  matches (§21) and resumes after the cursor's place. A decoder refuses a payload whose scope, mode, text
  or score is not one a fresh search could have produced, with the one invalid-cursor
  text.
- owners follows the owner identity, bytewise, over owners with at least one live
  Topic. Bytewise is not numeric: native IDs that differ only in a decimal suffix
  order as text.

owners is deliberately the one read that crosses owners: it lists every owner
that has a live Topic with its counts, to admin alone, and returns no key or
value. It is the only read without an owner in its statement.

### One snapshot per page

Each page is read in one read-only transaction, which returns everything the
page needs: the Topic with its keys and values, the list rows with the owner's
usage, the owner rows. Display key, aliases, values and usage on a page are
therefore from one database state, and a write that commits meanwhile shows on
the next page or not at all. A read takes no lease and never waits for one: a
staged add's Topics and values are not live until its publish (§9, §11), so
they appear in no page before it.

### Liveness

The get and list statements decide liveness through the shared forms (§11), the
Topic form for Topics and the set form for values, never their own predicate. A
staged, removed, collapsed or deleted row is invisible to a read for the same
reason it is invisible to a count.

The owners read is the exception. It decides liveness from the owner record's
live-Topic counter (`topics_used > 0`) through the partial index
`topic_owners_with_topics`. The counter changes only in visible commits, so a
staged write leaves it untouched and stays invisible to owners as to the others.

### The budget rule

A page holds at most the lesser of `k` and the budget still left
(`max_total` less the delivered count), and the default budget is the largest
signed 64-bit integer, so arithmetic never overflows and a default chain
delivers everything. Search alone defaults to 100, so its default chain stops
there. A `k` or `max_total` beyond 64 bits never reaches core:
each surface refuses it at tier 1 with its own text (§7, §8). Each read takes one row more than its limit to learn
whether items remain. `has_more` is true when items remain and the budget
allows another page; `more_beyond_budget` is true when items remain and the
budget is spent. A Topic cursor whose delivered count equals its `max_total` is
consistent and answers an empty final page: it reads with a limit of zero, which
still reports whether items remain after its position. This is Topic cursors
only; message cursors keep their stricter rule.

### The encoder

A get result carries value text that must read back byte for byte, so Topic
results are encoded by `core.EncodeTopicResult` without HTML escaping: `<`, `>`
and `&` are written as they are. Only what JSON requires, and U+2028 and U+2029,
is escaped, all losslessly. The MCP text and the CLI's `--json` bytes are the same
encoding, the CLI's with one added newline.

### Not here

Reading the survivor through any of its keys includes outstanding merged-in
rows (§23). Completing their physical move changes neither positions nor the
get/list keysets. Reads use the shared query-log step (§24) and never consult
the message availability gate or the ingest gate. Get, list and owners never
consult the embedder; search's explicitly supplied embedding inputs are §25.

## 18. Status figures

`recall status` and `recall_status` carry an optional `topics` block with the
caller's Topic figures. The shapes and table lines are in
[Caller-scoped status](../reference/status-callers.md#caller-scoped-status). This
section records how the block is scoped and read. The code is
`internal/core/status_topics.go` (scoping and the bounded read) and
`internal/store/topic_status.go` (the figures); each file's header states its
part at code level.

### Who gets a block

The block follows the Topic caller classification (§1), not the personas
audience and not the message read gate, so it is independent of the caller
block:

- **An accepted owner** gets its own figures, in enforced and disabled modes
  alike. With `visibility.yaml` missing the caller block reads
  `not_recognized` (the message gate refuses every non-admin there) and the
  owner still gets its block, because Topic calls resolve the owner anyway
  (§1).
- **Admin** gets totals across every owner, under a config error too, because
  the config-error row of the Topic outcome table admits admin. Only during
  `topic_reembed`, with a current model recorded, its shape also carries
  `reembed_phase`; the object is absent during `message_upgrade`, in steady
  state and without a current model. Owners never receive it.
- **Open mode, a refused caller and an undeclared caller** get no block. Open
  mode stays byte-identical, and a refused caller learns nothing it was not
  told. A classification that cannot complete gives no block.

The block never goes through `withholdAdminOnly`: admin and owner differ by
shape (admin's totals have no owner figures and an owner's block no totals),
not by withholding.

### The count-and-subtract method

Status must answer within the 500 ms probe deadline at 175,000 values. Wide
sets are counted from covering indexes: owner figures count a Topic's rows and
its current-model rows; admin pending sums disjoint NULL-model, lower-model
and higher-model ranges. With no current model, admin instead includes the
NULL-model range and every non-NULL model. These are range seeks, and their
entry counts can span owners. Failed values use the sparse state index (§10),
and the non-live values among the remaining candidates are subtracted.
Pending also subtracts the derived backlog below. The non-live
candidates come from the places a value stops being live (a removed or
collapsed mark, a stage still staging or abandoned, a deleted or merged-away
Topic) and each candidate goes through the one liveness rule (§11), negated,
so only a value the rule rejects is subtracted. A value in several sets is
counted once. The awaiting count is small by nature and applies the rule row
by row.

Admin's phase progress uses the covering model/first-outcome index to count
current-model and other-model backlog ranges, then corrects the union of
sparse non-live and failed candidates once. Membership follows the
[derived backlog](topics-storage.md#the-derived-backlog): each live member counts exactly
once among re-embedded, phase-awaiting and failed. Failure takes precedence
even with a current-model vector. A nonfailed member with an old-key
current-model vector counts as re-embedded and awaiting key re-embedding.
The phase-awaiting correction uses `topicValueBacklogStateSQL`, the same
predicate as [the phase-end check](topics-embedding.md#the-topic-re-embed-phase). The phase
figures and other admin totals share one read-only snapshot inside the
existing bounded recovering probe. This status read uses no background
read-bound exception.

The read's cost grows with the number of value rows awaiting clean-up (rows of
deleted Topics and removed values not yet purged), so serve's clean-up limits
that cost. A CLI-only deployment that deletes very large Topics without ever
running serve can push it toward the probe deadline, which then omits the block.

- **States.** The [embedding state rules](topics-embedding.md#background-embedding-store-apis)
  make pending, failed and awaiting re-embedding mutually exclusive. These do
  not exhaust live values: embedded and backlog states also occur.
  The current model is compared inside the statement with the Topic embedding
  state record; without one no live value has a current-model vector.
  An owner's not-yet-searchable figure counts exactly live values without
  that vector, failed or not, so it overlaps the state counts. A failed value
  with a current-model vector contributes to admin's failed total but neither
  pending nor the owner's not-yet-searchable or awaiting figure. Failure
  takes precedence even when that vector has an older key version.
- **Never vec0.** The searchable fact is the value row's recorded vector
  model; the vector table is never read.
- **Usage from the counters.** An owner's Topics, values and bytes are its
  usage counters, which change only in visible commits (§11), so they are
  live-only without a count.
- **Staged and removed values** are excluded from the `topics` block:
  liveness is the rule of §11, not a second spelling of it.
- **Backlog members are never pending.** The [derived backlog](topics-storage.md#the-derived-backlog)
  is counted from the covering model/first-outcome index during
  `message_upgrade` and `topic_reembed`. Sparse non-live and failed corrections
  prevent double subtraction; the wide count never reads value rows one by
  one. Only pending subtracts the backlog; failed, awaiting-re-embedding and
  owner figures use their own predicates. A member without an incoming-model vector is
  not yet searchable during the message upgrade, whether failed or not.

### Owner scoping and the cross-owner read

An owner's statement binds its internal owner number to every part, so no
count reaches another owner's rows (§10). Admin's totals have no owner term:
they are one of the sanctioned cross-owner reads, with the owners listing, the
worker's ordinary-work and backlog selection, the phase-end check and the
sweeps. A total names no owner, and no owner's
figure can be told apart in it. Both reads run in one read snapshot on an open
store or one opened read-only, and an owner with no owner record reads as all
zeros without creating one.

### Failure omits the block

Status always answers. The classification and the read run together as one
probe, in a goroutine that recovers its own panics, under the per-probe
deadline. A read that fails, overruns the deadline or panics omits the block;
it is never partial, never an error and never a reason to refuse the status.
The recovery is one of the recovering paths listed in
[engineering-best-practices.md](engineering-best-practices.md). A test seam in
core (`SetTopicsStatusHook`) makes the read fail, overrun or panic.

### What status never reads

Status never reads `topics.yaml`: the block holds counts from the store alone,
no key, alias, value or limit. No Topic call's availability rules apply to it
(§4); the probe's deadline is the only bound.
