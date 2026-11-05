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

This document covers the Topic design shared by every Topic operation:
how a call's caller becomes an owner (§1), how admin names the owner it
acts on (§2), the error tiers and catalogue (§3), what a Topic call
never consults (§4), the usage read (§5), the shared descriptions
(§6), the CLI binding (§7), the MCP binding (§8) and staged writes and
the owner lease (§9), storage and isolation (§10), liveness (§11), the
key pipeline and the Unicode freeze (§12), the row budget (§13), the read
bounds and the hash index (§14), batch spacing (§15), how it is verified
(§16), the reads and Topic cursors (§17), the status figures (§18) and remove,
delete and deferred physical work (§19) and clean-up with the expired-lease
sweep (§20) and lexical matching and scoring (§21), keys, aliases and key versions (§22),
merge placement (§23), query logging (§24) and internal semantic and hybrid search
(§25) and [the embedder gate](#the-embedder-gate). Each section covers one concern.

The code is in `internal/core` (`topics_caller.go`, `topics_errors.go`,
`topics_describe.go`, `topics_usage.go`, `topics_querylog.go`, `topics_add.go`,
`topics_add_input.go`, `topics_embedtext.go`, `topics_alias.go`, `topics_merge.go`, `topics_staged.go`, `topics_read.go`, `topics_search.go`, `topics_semantic.go`, `topics_remove.go`,
`status_topics.go`, `cursor.go`'s Topic cursors), `internal/store` (`topic_read.go`,
`topic_add.go`, `topic_keys.go`, `topic_merge.go`, `topic_lexical.go`, `topic_knn.go`, `topic_awaiting.go`, `topic_remove.go`, `topic_purge.go`, `topic_embedstate.go`,
`topic_lease.go`, `topic_live.go`, `topic_owner.go`, `topic_lookup.go`,
`topic_txrecord.go`, `topic_spacing.go`, `topic_status.go`, `topic_embedwork.go`, `topic_embedselect.go`,
`topic_passes.go`, `topic_vecspace.go`), `internal/worker`
(`topic_cleanup.go`, `topic_model.go`, `topic_embed.go`, `topic_passes.go`), `internal/serve` (`runtime.go`'s `StartTopicBackground`),
`internal/topickey`,
`internal/config` (`topicsconfig.go`), the CLI
binding `cmd/recall/topic.go`, the MCP binding `internal/mcp/topics.go`
and serve's closure in `cmd/recall/serve.go`. Each file's header comment states its
part of this design at code level.

## 1. Caller identity

### One classification

One Topic caller classification in core decides every Topic call
(`Deployment.ClassifyTopicCaller` over an open store,
`Deployment.ClassifyTopicCallerStateDir` over a state directory). A
call carries the personas declaration unchanged
(`core.CallerDeclaration`, see
[Recorded deviation: caller declaration](engineering-best-practices.md#recorded-deviation-caller-declaration)),
and the classification turns it into one of three outcomes: admin, an
accepted owner, or the one caller-identity refusal.

It reuses two personas rules unchanged:

- **The admin compare** (`Deployment.isAdmin`): the admin secret's
  state is `present` and the declaration matches it in constant time
  ([The refusal order](read-path-visibility.md#the-refusal-order),
  admin invariants).
- **The acceptance rule** (`resolveCaller`): a well-formed poster ID,
  its instance configured in `connectors.yaml`, a known poster, not
  gone, and a bot or listed in `human_callers`
  ([Acceptance](read-path-visibility.md#acceptance)).

It never runs the message gate's steps, never builds a visible set,
and never reads grants, denies, memberships, `membership_max_age`,
`enforce` or the visibility-config-missing condition. Topics are
scoped by owner, not by message visibility: those settings decide
which messages a caller sees, and none of them says who a caller is.
Changing any of them, with `human_callers` fixed, changes no Topic
outcome.

### Outcome by deployment state

By `core.Deployment.Kind`:

| Deployment | Declaration equals the admin secret | Accepted declaration | Any other declaration, or none |
|---|---|---|---|
| Open mode | caller-identity refusal | caller-identity refusal | caller-identity refusal |
| Connector deployment, enforced, `visibility.yaml` present | admin | owner | caller-identity refusal |
| Connector deployment, disabled (`enforce: false`) | admin | owner | caller-identity refusal |
| Connector deployment, `visibility.yaml` missing | admin | owner (no human callers are listed) | caller-identity refusal |
| Config error (one-shot CLI only; serve does not start) | admin | caller-identity refusal | caller-identity refusal |
| Unresolved or unknown kind | caller-identity refusal | caller-identity refusal | caller-identity refusal |

Open mode refuses every caller because it does not tell callers apart,
so no owner could be named. Under a config error only the admin
compare runs and no record is read. A deployment of the zero or an
unknown kind fails closed. Admin exists exactly where personas offers
admin access ([The admin check](read-path-visibility.md#the-admin-check));
Topics add no admin channel.

What the classification reads: the deployment kind, the admin compare
and an undeclared caller read nothing. Only a declared non-admin in a
connector deployment goes on to the acceptance rule, which reads that
poster's record.

### The owner

An accepted caller's owner is the ID of its stored poster record,
bytewise the declared value. Two callers declaring the same identity
are the same owner. Classification runs on every call against the
database as it is then, and nothing is cached between calls: a poster
that becomes gone, or a bot flag that becomes known, applies on the
next call.

### Without `visibility.yaml`

In a connector deployment without `visibility.yaml`, the message gate
refuses every non-admin at its step 3 (`visibility config missing`)
and status reports the caller as `not_recognized`. Topic calls resolve
the owner there anyway. Owner scoping does not depend on message
visibility, and the file's absence leaves `human_callers` empty, so
only bots are accepted: no human gains Topic access from a missing
file. This is a deliberate departure from personas: the same caller is
not recognized by status and is an owner to Topic calls.

### Where the deployment comes from

- **Serve** classifies against the deployment and admin secret it
  resolved and loaded at start, over its open store, as message
  queries do.
- **A one-shot call** resolves the deployment on every invocation with
  `core.ResolveTopicDeploymentStateDir`, which is
  `core.ResolveDeploymentStateDirReadOnly`: it never sets the
  enforcement latch ([The latch](read-path-visibility.md#the-latch)),
  never opens the database for writing, and never creates or migrates
  it. A config problem yields a config-error deployment, in which admin
  alone may proceed. The admin secret is then loaded
  (`Deployment.LoadAdminSecret`) before classification. Classification
  reads the poster records through the read-only records view
  (`store.WithReadOnlyRecords`), and only when a declaration must be
  resolved. A missing database is available and empty, so every
  declared poster is unknown. An existing database that cannot be
  opened or read is the tier-2 error (§3). A refused call leaves the
  database file's bytes and `user_version` unchanged.

Nothing on the Topic path writes the disabled-mode warning
(`core.DisabledModeWarning`).

## 2. Admin targeting

Admin owns no Topics. Every admin call acts on exactly one owner,
named by the admin-only parameter `owner`. A parameter is supplied
whenever it is present, the empty string included. Targeting is two
steps, because its checks fall in two tiers and tier-5 checks run in
each operation's documented parameter order:

1. **`TopicCaller.Target`** runs tiers 3 and 4 only. Each operation
   runs it right after classification, before any tier-5 check. It
   refuses a zero caller (tier 3), a non-admin that supplied `owner`
   and an admin with no `owner` (both tier 4). Otherwise it returns a
   `PendingTopicTarget`.
2. **`PendingTopicTarget.CheckOwner`** is the tier-5 owner
   well-formedness check. Each operation runs it at `owner`'s
   documented position among its own tier-5 checks: add's order is
   key, values, owner, intent, so an admin add with an invalid key and
   a malformed owner gets the key error. When the operation takes a
   cursor, cursor exclusivity is its first tier-5 check and the owner
   check follows it. An admin-issued cursor carries its
   target, so an admin call with a cursor never gets the owner-required
   refusal.

The pending target holds the unchecked value and exposes nothing. Only
`CheckOwner` yields a usable `TopicTarget`, so no operation can act on
an owner it has not checked or skip tier 4. The outcomes of both steps:

| Caller | `owner` | Outcome | Step |
|---|---|---|---|
| Accepted owner | not supplied | its own identity | `CheckOwner` |
| Accepted owner | supplied, any value (empty and its own identity included) | tier 4, `admin caller required` | `Target` |
| Admin | not supplied | tier 4, `owner required: name the bot whose Topics this admin call acts on` | `Target` |
| Admin | not a well-formed poster ID (`ident.ParsePosterID`), empty included | tier 5, `owner: not a well-formed caller identity` | `CheckOwner` |
| Admin | a well-formed poster ID | that owner | `CheckOwner` |

- The tier-4 refusal is byte-identical whatever the value and whether
  that owner has Topics. It reuses the operator-command text
  (`core.RefusalAdminCallerRequired`).
- A well-formed target need not be known to recall. A read of an owner
  with no Topics answers as all zero.
- The admin secret's strength rule makes it unparseable as a poster ID
  ([Secrets](engineering-best-practices.md#secrets)), so a target equal
  to the secret gets the tier-5 error like any malformed value. The
  target is never compared with the secret, and no text echoes it.
- A refused (zero) caller reaching the step gets the tier-3 refusal:
  the step fails closed.

Later operations add their own targeting inputs (`owners`, which takes
no `owner`, and admin-issued cursors) to the same two steps.

## 3. Errors and tiers

### One error per call

A refused Topic call reports exactly one error: the one of the earliest
tier that applies. Within a tier, parameters are checked in their
documented order and items by position, lowest first. The tiers, in
order:

1. **Parse and decode.** CLI parsing and MCP argument decode and
   schema. These texts belong to the bindings, not the catalogue. On a
   one-shot CLI call three more errors follow tier 1 and come before
   tier 2, in this order: an invalid `topics.yaml`, an invalid
   `RECALL_QUERY_LOG`, an unreadable input file.
2. **Database.** `database unavailable`, exactly, with no timeout
   suffix (the availability reason text): the database probe reports
   down, there is no store, the read-only resolution cannot open or
   read an existing database, or a database read of the call fails.
3. **Caller identity.** `accepted caller identity required` (§1).
4. **Admin targeting.** `admin caller required` and the owner-required
   text, from `TopicCaller.Target` (§2).
5. **Argument validation.** `owner: not a well-formed caller identity`
   comes first among the `owner` checks. It is
   `PendingTopicTarget.CheckOwner`, run at `owner`'s documented
   parameter position (add: key, values, owner, intent) and after
   cursor exclusivity when the operation takes a cursor.
6. **Embedder.** Embedding backend unavailable (semantic and hybrid
   search only).
7. **Limits.** Total raw text bytes, then supplied-item count, then the
   applicable key and value (or alias) size caps by position, then the
   embedding bound. Both call limits apply before deduplication, including
   no-ops and missing targets. Every item's tier-5 validation runs first,
   even beyond either limit. The caller contract and exact refusals are in
   [Topic input](../reference/topic-data.md#topic-input).
8. **Conflict.** The key conflict and the last-key refusal.
9. **Caps.** Topic, then value, then storage.

A semantic or hybrid query refused whole by the embedding backend
has a terminal, tier-less refusal after every other check (§25). It adds no
tier: `TopicErrorTier` reports no tier for it.

The catalogue holds the texts of tiers 2 to 5 that usage needs and the
texts add needs (tier 5 key and value rules, tier 7 limits, tier 9
caps); each operation adds its own texts, in tier order, as it is
built.

### The tier-3 refusal

`accepted caller identity required`
(`core.RefusalAcceptedCallerIdentityRequired`, beside the personas
refusal texts) is the one refusal for every cause: nothing declared,
an unrecognized declaration, a wrong admin secret, open mode, a config
error and an unresolved deployment. It is byte-identical for all of
them, never echoes or depends on the declaration, names no cause, and
mentions neither admin nor any owner. The message gate keeps its own
texts (`caller identity missing`, `caller not recognized`,
`visibility config missing`); Topic calls never use them.

### One catalogue

Every text from tier 2 down is one constant in
[`internal/core/topics_errors.go`](../../internal/core/topics_errors.go),
identical on both surfaces. A refusal is a `core.TopicError`: a catalogue text
and its tier, or the terminal tier-less query refusal. Its `Error()` is exactly the text, with no
prefix, request id or wrapping prose, so a surface renders it
unchanged. Only core builds one, and only from the catalogue. Every
`TopicError` unwraps to `core.ErrTopicRefused`, and `errors.Is`
matches a catalogue entry by tier and text. A `TopicError` carries no
rejection class, so no invocation-log row is written for it.

Parameter names in texts are MCP property names (`owner`), never CLI
flag spellings.

### What a text never holds

No Topic error text, at any tier, holds text the caller submitted:
never an owner, key, alias, value, query or cursor, never the
declaration. Catalogue texts are constants, so nothing is formatted
from caller input; a refusal of the owner `work:U0EXAMPLE01` reads the
same as a refusal of any other value. A store error is dropped at the
core boundary, never wrapped into a Topic error, so no store text
reaches a caller either. The only formatted parts operations may add
are numbers recall writes itself, such as positions.

## 4. What a Topic call never consults

Topic calls never pass the message query availability gate
(`core.WithAvailability`), the ingest gate or the embedder gate, and
usage never embeds. Topic operations take their own option type,
`core.TopicOption`, so no message-path option (the `QueryOption`s,
`AnnotateOption`s) can be given to one. Calls consult the database probe;
the semantic and hybrid path also consults its supplied embedder
probe (§25). A model upgrade, an
upgrade-in-progress status, a down chunker, a missing ingest source
and connector health never refuse a Topic call.

The classification, the usage read and the add read poster records and Topic
tables, never messages, so they take no message read decision
([read-path-visibility.md §12](read-path-visibility.md#paths-that-deliberately-take-no-decision)).

## 5. Usage

Usage reports one owner's Topic, value and byte usage beside the limits
configured in `topics.yaml`.

### Two forms

- `core.TopicUsage`, over an open store: the form for serve, which
  passes the deployment and admin secret it loaded at start, its Topics
  config and its database probe.
- `core.TopicUsageStateDir`, over a state directory: the one-shot
  form, which reads only (below).

Both take a `core.TopicRequest` (the declaration, `owner`, `intent`,
each with whether it was supplied), which later operations' requests
extend. `intent` is recorded only in the query log and has no effect on the result.

### Call order

Each form stops at the first error:

1. tier 2: the database probe, when one is given, reports the database
   down (the open-store form also treats a nil store as down);
2. tier 3: the classification (§1), whose failure to read the poster
   records is tier 2;
3. tiers 4 and 5: admin targeting (§2);
4. the usage read of the acting owner; a read failure is tier 2.

### One owner, one snapshot

The read (`store.Store.TopicUsage`, `store.ReadTopicUsage`) takes the
owner and applies it in the statement itself: it finds the owner
record by identity through `topic_owners`' unique `owner` index, so it
never reads another owner's row or scans the owner table. The
figures are the owner record's usage counters, which change only in
visible commits, so usage is never recomputed from Topics or values.
`bytes_used` counts the owner's live values' bytes plus every key of
every live Topic. The read runs in one read-only transaction, so every
figure comes from one database state. An owner with no owner record
reads as all zero, and the read never creates the record.

### The read-only form

`TopicUsageStateDir` does its own work without a writer: classification
reads through the read-only records view and usage through `store.ReadTopicUsage`, which opens the existing
database read-only. A missing database, or one whose `user_version` is
below 15 (before migration 015 created the owner table), reads as all
zero with no error. The shared logging step (§24) may open an existing
database for writing after the outcome; it never creates one for logging.
An existing database that cannot be opened or read is tier 2.

### The result

The result has six keys, in this order: `topics_used`, `topics_limit`,
`values_used`, `values_limit`, `bytes_used`, `bytes_limit`. The limits
are `topics.yaml`'s Topic cap, value cap and storage cap, or their
defaults when the call is given no config. For an admin call every
figure describes the target owner. No Topic result carries a request
id, timestamp, author or internal ID.

`core.EncodeTopicResult` is the one JSON encoding of a Topic result
(objects indented two spaces, no trailing newline), so every surface
that prints a result's JSON prints the same bytes.

## 6. Descriptions

One description per Topic operation, defined once in
[`internal/core/topics_describe.go`](../../internal/core/topics_describe.go),
is both the MCP tool description and the CLI command's long help; the
file also holds the `recall topic` group help. No binding keeps its own
copy, so the two surfaces cannot drift. Each description names
parameters by their MCP property names with the CLI flag alongside,
states parameters in documented order with their defaults, the result
shape, the refusals in tier order, the admin `owner` rule, that Topics
are private to their owner, and that Topics are unrelated to the
`topic_summary` field. Every refusal text it quotes is the catalogue's
constant, never retyped. Examples use placeholders only.

### Atomic write completion

The six public write shapes and exact vocabulary live in
[Topic write results and retries](../reference/topic-overview.md#topic-write-results-and-retries).
Public core results describe the state at the attempt's atomic completion,
including missing and already-satisfied inputs; list positions preserve order
and duplicates. No surface reconstructs historical effects from store counters.
Concurrent complete writes must admit a valid serial order; later writes can
immediately change the state just reported.

Each attempt rechecks owner/admin authorization and resolves keys within the
owner's current state. A repeated key can address a recreated or reassigned
Topic; it never selects an old target. Unchanged relevant state yields identical
results without extra values, key changes, usage charges or embedding work.
An intervening writer can require reassertion under ordinary caps, alias
conflicts and last-key refusals. Add can recreate a missing Topic with supplied
values; remove, delete and aliases never create one. Last-value removal deletes
the Topic even though its result only confirms value absence. Removing the
addressing alias leaves the survivor; a repeat through the missing key confirms
per-input `not_set` and cannot alter an alias of another Topic. Missing-target
alias add also reports per-input `not_set`: the requested addition was not
achieved, without claiming those folded keys are globally unused.

Merge confirms `merged` only when both supplied keys currently resolve to the
same live survivor, including retained deferred relationships, complete inline
source retirement and completed deferred cleanup (§23). Missing keys report
`not_found`; reassigned keys resolve to their new live Topics and follow the
ordinary merge checks and effects. Physical source records are retired when
work permits and never retained as receipts.

## 7. The CLI binding

`recall topic` is a command group with the subcommands `add`, `remove`,
`delete`, `get`, `search`, `list`, `usage`, `alias-add`, `alias-remove`, `merge` and
`owners`, in that order (the unknown-subcommand text's). The binding
(`cmd/recall/topic.go`)
parses, calls core's state-directory forms and renders. It checks no
identity, emptiness or well-formedness: every rule from tier 2 down is
core's, so the CLI and MCP texts cannot differ. `recall topic` alone
prints the group help and exits 0.

### Order of a one-shot call

After tier 1, a Topic call runs these steps and stops at the first
error:

1. resolve the state directory;
2. load `topics.yaml` (below);
3. resolve `RECALL_QUERY_LOG`: an invalid value is its existing message;
4. resolve the deployment read-only (§1), where an unreadable existing
   database is tier 2;
5. load the admin secret (below);
6. core's tiers 3 to 5 and the operation (§1 to §3);
7. render.

`recall topic add` and `recall topic remove` read their `--values-file`, and
`alias-add` and `alias-remove` their `--aliases-file`, between steps 3 and 4
(below); `delete` has no such step.
So with several faults at once the caller sees the earliest: a parse
error, then an invalid `topics.yaml`, then an invalid `RECALL_QUERY_LOG`,
then an unreadable input file, then a database that cannot be read,
then the caller-identity and targeting refusals. The enforcement latch stays
unset. An operation may create an empty migrated database before a late
refusal; that call cannot log into the database it created. A late refusal
may log into an existing database (§24). Read-only opens may leave empty
`-shm`/`-wal` files.

### `topics.yaml`

The Topic caps come from `topics.yaml` at the state-directory root.
`recall serve` loads it once, at start. A one-shot Topic call loads it on
every call, at step 2: after tier 1, before anything else it reads, and
with nothing cached, so an edit or a deletion shows on the next call.
The loader (`config.ReadTopicsConfig`) is pure: it reads only the file,
never a database, an environment variable or the embedder. No other
command reads the file, and status never reports it.

- **Decoding.** The file is walked strictly as a YAML node tree in
  `connectors.yaml`'s and `visibility.yaml`'s house style: one document,
  aliases resolved, a repeated key refused. A whole number is decided
  from the raw scalar text (an untagged plain scalar: an optional sign,
  then `0` or decimal digits not starting with `0`), never from the YAML
  tag, so a leading zero, hex, octal, underscores, a float, a boolean, a
  quoted string, a list or a mapping is not one. Emptiness is checked
  before type. Magnitudes are parsed without overflow.
- **Defaults.** An absent, empty, whitespace-only, comment-only or
  `null` file means every default; a key the file does not set keeps its
  default. The five keys and their defaults are spelled only in
  `internal/config`.
- **Precedence.** Of the problems a file has, one is reported: the first
  class that applies in this order (file unreadable, not parsable as
  YAML, unknown key, value of the wrong type, empty value, whole number
  too large, not positive, sum above the embedding bound), then the
  earliest position. Its line is `topics config "<path>" invalid:
  <problem>[ (key <key>, line <n>)]`, built from the schema and never
  from a value in the file. The operator-facing texts are in
  [setup.md §3g](../operator/setup.md#3g-topicsyaml).
- **The bound.** `max_key_bytes + max_value_bytes + overhead` must not
  exceed the embedding bound B. B and the overhead are core constants
  (`core.TopicEmbeddingBound`, `core.TopicEmbeddingOverhead`); config
  cannot import core, so it keeps a pinned copy
  (`config.TopicsEmbeddingBound`, `config.TopicsEmbeddingOverhead`) and a
  test holds the two equal.

An invalid file on a Topic call is the typed error printed as `recall:
<line>` with nothing else read, and, like every Topic error from step 1
on, it carries no rejection class, so it writes no invocation-log row.

### The admin secret

The secret is loaded on every call, at step 5. A Topic command is a
secrets-file reader in a connector deployment and under a config error,
and reads nothing in open mode ([Secrets](engineering-best-practices.md#secrets),
Readers). A rejected or insecure secret writes its one fixed line first
on stderr, ahead of any refusal, and admin stays disabled; stdout and the
exit code are what they would be without it. A Topic call never writes
the disabled-mode warning.

### Add's and remove's value input

`recall topic add <key> [<value>...]` and `recall topic remove <key>
[<value>...]` feed core's one value accumulator (`core.TopicValueInput`) with
the positionals after the key, then the content of `--values-file <path>` (`-`
is standard input). Both use one reader and one counting, so what follows
holds for each; they differ only in the command named in the unreadable-file
text. Positions are
0-based over that combined list. Core's accumulator, not the binding,
computes every value fact, so the CLI and MCP agree on the same bytes.

`alias-add` and `alias-remove` use the same reader with `--aliases-file` and
`core.NewTopicAliasInput`, the accumulator's alias mode. It computes the key
pipeline facts (§12) as the bytes arrive; the bindings never trim, repair or
fold them. All the streaming, splitting and error-order rules below apply,
with the alias command and its file flag in the unreadable-file text. The
caller-facing input contract is [Topic input](../reference/topic-data.md#topic-input).

- **Streaming.** The file is read in fixed-size chunks and handed to the
  accumulator as it goes; the binding never holds the whole input, and the
  accumulator drops retained bytes and per-item records once either call
  limit is passed, so memory does not grow with the input. Byte and item
  totals and every item's validation still run, so refusals retain their
  true totals, positional order and tier precedence. The fixed shared-core
  constants are `TopicPerCallLimit` and `TopicPerCallItemLimit`; bindings
  enforce no separate limits and configuration adds no setting.
- **NUL splitting.** Items are separated by U+0000. One trailing U+0000 is
  dropped, so empty content adds nothing, content with no U+0000 is one
  item, and a lone U+0000 is one empty item (core refuses it by position).
  A multi-byte rune cut by a chunk end is judged whole.
- **The unreadable-file order.** A file that cannot be opened or read is
  one fixed text, `topic add: --values-file: cannot read the input` (for
  remove, `topic remove: --values-file: cannot read the input`): it
  names the flag, never the path, whether the input was `-`, or any
  content. It is reported after an invalid `topics.yaml` and an invalid
  `RECALL_QUERY_LOG` and before tier 2, so a run with no readable input never
  reaches the database. It carries no rejection class and writes no
  invocation-log row, like every error from step 1 on.
- **No signal handling.** The command installs no handler: a staged add,
  remove or alias add killed mid-way leaves its lease to expire (§9). A killed
  remove leaves every value live, and a killed alias add leaves every key as
  it was.

`recall topic delete <key>` takes the key alone (one positional at most, so a
second is `topic delete: too many arguments`), reads no input and has no step
between 3 and 4. Remove, delete and add take `--owner`, `--intent` and `--json`
as core's presence tracking counts them (below). The one-shot CLI runs no
clean-up: the rows a remove or delete leaves are reclaimed by a serve (§20).

### The reads' flags

`get`, `list` and `owners` (and `search`, below) share `--k`, `--max-total`, `--cursor`, `--owner`,
`--intent` and `--json`; `get` also takes its one positional, the key. `owners`
parses `--owner` only so that core refuses it (admin: `owner: not accepted by
this operation`; anyone else: `admin caller required`, as owners is admin
only). The binding decides nothing about them:

- **Presence.** A flag counts as supplied whenever it is given
  (`Changed`), `--cursor ""` and an empty key included, and core's presence
  tracking does the rest: the defaults, the ranges, the cursor's validity and
  exclusivity are core's, so both surfaces give the same texts.
- **Integers.** `--k` and `--max-total` are signed 64-bit flags. A value that
  does not parse as one (a fraction, text, or a magnitude past 64 bits) is
  pflag's invalid-value error, worded `<command>: invalid value for flag --k`
  (or `--max-total`): a tier-1 `cli_parse` text that names the flag and no
  value. A value that parses reaches core whole, so the largest signed 64-bit
  integer works and `k: must be >= 1 (got <n>)` and the other range texts are
  tier 5, identical on both surfaces. MCP refuses the same input at its own
  schema (§8): that difference is the tier-1 exemption from parity.
- **Tables.** A successful page prints one of these shapes, each ending with
  the pagination trailer `recall query` prints (`renderPaginationTrailer`).
  `get`: the
  `display key:` and `aliases:` lines, a `VALUE` column of Go-quoted values in
  add order, or only `--- Topic not found` for a missing key (exit 0). `list`:
  columns `DISPLAY KEY`, `ALIASES`, `VALUES`, a usage line, then the trailer.
  `owners`: columns `OWNER` (as stored, not quoted), `TOPICS`, `VALUES`,
  `BYTES`. An alias cell is Go-quoted, comma-separated, `-` when empty, as on
  get's `aliases:` line. The exact forms are in
  [topic-reads.md](../reference/topic-reads.md#recall-topic-get).
- **`--json`.** The page's `core.EncodeTopicResult` bytes plus one newline,
  as for every other Topic command (below).

`search` (`newTopicSearchCmd`) is a read that shares those paging flags and
presence tracking (`--k`, `--max-total`, `--cursor`, `--owner`, `--intent`,
`--json`) and adds `--key` and `--mode`. Its `<text>` is the one optional
positional (absent with a cursor; core refuses a fresh call without it), so a
second is `topic search: too many arguments`. `--key` is search's spelling of
the Topic scope; `get` takes the key as its positional. The binding passes
`--mode` through unjudged, `--mode ""` included: the mode rules, the 8,000-byte
text limit and the tier-6 refusal are core's (§21), so both surfaces give the
same texts. Its tables are `SCORE` and `VALUE` within one Topic (`--key`) and
`SCORE`, `DISPLAY KEY` and `VALUE` across Topics, scores printed to four
decimals as `recall query` does, then the pagination trailer; a `--key` that
names no Topic prints only `--- Topic not found` and exits 0
(`renderTopicSearchTable`). The exact forms are in
[topic-reads.md](../reference/topic-reads.md#recall-topic-search).

### Parse texts and rendering

No Topic parse text holds an argv token. The group replaces pflag's prose
with fixed texts that name the command, the defined flag where one is
involved, and the problem class: an unknown flag (with the hint that a
value beginning with `-` goes after `--`), a flag that needs a value, an
invalid flag value, and unparsable flags. A command's positional maximum
(zero for `usage`, `list` and `owners`; one for `get`, `delete` and `search`;
two for `merge`; `add`, `remove` and both alias commands take any number)
gives `<command>: too many arguments`. Missing merge arguments reach core with
their presence flags unset. A stray name
under the group gives `topic: unknown subcommand (want one of: <names>)`,
which lists the subcommands the group has, in the documented operation
order, and never the name given, whether the parse otherwise succeeded or
met a flag error after the name. All of these are `cli_parse` rejections.

Errors print as `recall: <text>` on stderr and exit 1, with nothing on
stdout. Successful write rendering follows the canonical
[state result catalogue](../reference/topic-overview.md#topic-write-results-and-retries):
only `POSITION`/`OUTCOME` rows for add, remove and aliases, `state: absent` for
delete, and outcome plus applicable missing parameter for merge. Reads retain
their tables described above. With `--json`, `core.EncodeTopicResult`'s bytes
plus one newline match the MCP tool's text. The binding derives no historical
flags or change counts from internal store results.

### Rejection records

A tier-1 Topic rejection is recorded under its own keep-rule, which keeps
only recall's own names and never a token the caller typed. The rule, the
unknown-subcommand row and the tiers that write no row are in
[Recorded deviation: caller declaration](engineering-best-practices.md#recorded-deviation-caller-declaration),
beside the unknown-name rule it runs ahead of.

## 8. The MCP binding

`recall_topic_usage` is the MCP tool for the usage read, `recall_topic_add`
the one for an add, `recall_topic_remove` and `recall_topic_delete` the ones
for the two removing writes, and `recall_topic_get`, `recall_topic_search`,
`recall_topic_list` and `recall_topic_owners` the ones for the four paged
reads. `recall_topic_alias_add` and `recall_topic_alias_remove` bind the two
key-changing writes; `recall_topic_merge` binds merge. The binding
(`internal/mcp/topics.go`) decodes arguments, checks their shape, takes
the caller from the request header, calls the closure and renders. Like
the CLI binding it checks no identity, emptiness or well-formedness:
every rule from tier 2 down is core's.

### Registration

The tool is registered through the canonical tool list (`toolNames`), the
one source of `tools/list` for serve and the `recall mcp-stdio` bridge, and
is appended after the message and poster tools, in operation order (usage,
add, remove, delete, get, list, owners, search, alias add, alias remove, merge), which
makes nineteen tools in all. Its description is
core's usage description (§6), byte for byte, and its input schema is
hand-written: an object with `additionalProperties: false` and the string
properties `owner` and `intent`, types only (no required, enum, length or
format), in documented order. `recall_topic_add`'s description is core's add description, and its schema
has `key` (string), `values` (array of strings), `owner` and `intent`
(strings), in documented order and types only. `recall_topic_remove` has
add's schema (the same constant) and `recall_topic_delete` has `key`, `owner`
and `intent`. Both alias tools share `topicAliasInputSchema`: `key` (string),
`aliases` (array of strings), `owner` and `intent` (strings), in documented
order, types only. `recall_topic_get` has `key`
(string), `k` and `max_total` (integers), `cursor`, `owner` and `intent`
(strings); `recall_topic_list` and `recall_topic_owners` have the same without
`key`. `recall_topic_search` (`topicSearchInputSchema`) has `text`, `key`
and `mode` (strings), `k` and `max_total` (integers), then `cursor`, `owner`
and `intent` (strings), in documented order and types only: no `required`,
so a missing or blank `text` is core's tier-5 text, never a schema error, and
no `enum` on `mode`. Its `text`, `key`, `mode` and `cursor` are decoded raw like
every string argument. Each description is core's, byte for byte (the `Topic*Description`
helpers), the one the CLI's long help shows. The closures
(`Deps.TopicUsage`, `Deps.TopicAdd`, `Deps.TopicRemove`, `Deps.TopicDelete`,
`Deps.TopicGet`, `Deps.TopicSearch`, `Deps.TopicList`, `Deps.TopicOwners`,
`Deps.TopicAliasAdd`, `Deps.TopicAliasRemove`, `Deps.TopicMerge`) are required like every other closure,
so an assembler that omits one fails at construction. The handler runs behind the same panic guard as every tool.

`recall_topic_merge` uses `topicMergeInputSchema`: `into_key`, `from_key`,
`owner` and `intent`, all strings, in documented order and types only. Its
description is `core.TopicMergeDescription()`, shared unchanged with the CLI.
Serve's `buildTopicMergeClosure` calls the store form with `topicReadOptions`,
including the deployment, config and database probe; it passes the request
context through and adds no message availability, ingest or embedder gate.

A call runs in this order: the schema check, the raw decode, the caller
from the request header (never an argument, as for every tool), the
closure, the render.

### Raw decoding

Every string argument is decoded from the raw argument bytes by a scanner
in `topics.go`, without repair: invalid UTF-8 inside a string reaches core
as received, an unpaired surrogate escape becomes its three generalized
UTF-8 bytes, a valid surrogate pair and every other escape decode as
usual, and U+FFFD is never introduced. Arrays of strings, `values` and
`aliases`, are decoded the same way, element by element, in order: each
element is exact bytes, and an
element that is not a string is the wrong type, so no element is dropped or
coerced. The elements feed the same accumulator mode the CLI feeds (alias
mode for `aliases`), so positions, the per-call limit and every value or key
rule are core's. A property is supplied whenever it
is present, the empty string included; absent, empty or `null` arguments
are the empty object.

An integer property (`k`, `max_total`) is read from the number's own text,
parsed exactly as a signed 64-bit integer, so the largest value arrives
without the loss a float64 decode would cause and a fraction or an exponent
(`1.0`, `1e3`) is not an integer. The schema check has already refused every
number that is not one (below), so the closure receives only exact `int64`
values with their supplied flags.

The reason is parity. Core rejects the same bytes with the same tier-5
error at the same position whichever surface carried them, and the CLI
receives bytes unrepaired. `encoding/json` replaces both kinds of bad
input with U+FFFD, which would let a malformed value through as a
different, valid one on MCP only.

### Schema errors

The schema check is the existing validator in a Topic mode: it decides
each violation from the structure of the argument object, never from the
schema library's prose, which can quote values. It reports one violation,
in this choice order: documented properties in documented order, each for a
wrong type and then, for an integer property, for a number that is not a
signed 64-bit integer, then unknown properties in object order. The texts are fixed
and name a property and a violation class, never a value:

- `recall_topic_usage: invalid arguments: <property>: wrong type (want string)`
  (for an array property, `want array of string`; for `k` and `max_total`,
  `want integer`)
- `recall_topic_list: invalid arguments: k: not a signed 64-bit integer`
  (`max_total` likewise; get and owners as their own tool)
- `recall_topic_usage: invalid arguments: "<property>": unknown property`
  (the name quoted, as it is a caller's spelling)
- `recall_topic_usage: invalid arguments: arguments must be a JSON object`

These are tier 1: they belong to the binding, not the catalogue, and no
closure runs on one. The integer text is the MCP half of the reads' tier-1
exemption from parity: the CLI refuses the same input at flag parsing with its
own text (§7), and an integer that is in range but outside a rule's range is
tier 5 and the same on both. They are `mcp_schema` rejections; the row keeps the
argument object's property names in object order and replaces every value
with `core.CallerPlaceholder`, or is the placeholder alone when the
arguments are not an object. A Topic tool has no handler-stage raise site
before its closure, so it writes no `mcp_handler` row, and as a
registered name it never writes an `mcp_dispatch` row. The invocation-log
rule is in
[engineering-best-practices.md](engineering-best-practices.md#recorded-deviation-caller-declaration).

### Rendering

A Topic error from tier 2 down renders bare: its catalogue text as the
tool error, with no tool-name prefix and no request id, so it is the
text the CLI prints after `recall: `. An error that is not a Topic error
renders as `database unavailable`, never with its own prose. A success is
`core.EncodeTopicResult`'s bytes as the one text content, beside the same
result as structured content. The structured content is those bytes
themselves (a `json.RawMessage`), not the result value: the SDK marshals a
value with HTML escaping, which would turn a get value holding `<`, `>` or `&`
into something other than the text. So for every Topic tool the text equals
the CLI's `--json` output minus its final newline, and the structured content
decodes to the same value.

### The request-end tie

go-sdk runs a tool call on a context detached from the HTTP request, so a
dropped POST would not cancel it, and serve has no event store to resume a
result written to a request that has ended. For the Topic write tools
(`topicWriteToolNames` in `internal/mcp/requestend.go`, today
`recall_topic_add`, `recall_topic_remove`, `recall_topic_delete`,
`recall_topic_alias_add`, `recall_topic_alias_remove` and `recall_topic_merge`) serve therefore ties
the call's context to the POST's own: the moment the request ends before the
result is written, the call is
cancelled and a staged write (an add, remove, alias add or merge) abandons its stage
and releases its lease (§9). Delete and alias remove are one transaction and
hold no lease; they are in the same set, so their contexts are tied the same
way, but there is no stage to abandon.
The mechanism has two halves. `trackRequestEnd` wraps serve's HTTP handler:
it first deletes any `X-Recall-Request-End` header the client sent, then for
a POST sets it to a fresh random token and records the request context under
it until the handler returns. `cancelOnRequestEnd` wraps the Topic write
handlers, reads the token from the request's header map and ties the call
context to the recorded one. A client header can neither trigger nor suppress
the tie. Every other tool is untouched, and a
call that arrives with no token (an in-memory transport) is not tied. The
reads (`recall_topic_usage`, `recall_topic_get`, `recall_topic_search`,
`recall_topic_list` and `recall_topic_owners`) are not Topic write tools: they
change nothing and hold no lease, so a dropped request leaves nothing to
abandon, and they are not in `topicWriteToolNames`. Search in particular is a
read, not a Topic write tool: request end does not cancel it, and the bridge
retries it.

The `recall mcp-stdio` bridge cancels its forwarded call when its client
closes stdin, and a killed bridge drops its HTTP connection, which this tie
notices. Cancellation is not a retry trigger. After a connection-level failure,
the bridge reconnects and retries all six Topic writes once with unchanged
arguments and caller declaration. Ordinary tool refusals are not retried; a
second connection failure returns the existing unavailable tool error without
a third attempt. Reads also retain one reconnection retry; a cursor is
stateless and continues the same requested page.

The write result is the attempt's atomic state, so a post-commit lost reply
can be confirmed or its requested state reasserted by the retry. A pre-commit
death publishes nothing. Exhaustion cannot establish that neither attempt
committed. Every attempt resolves keys and authorization again in current
owner state; no request ID, receipt or retained source record recovers the
historical effects. The request-end token above and query-log IDs (§24) are
internal bookkeeping, not replay identities. Lease checks, abandonment,
renewal, expiry and recovery still apply to each attempt (§9).

### Classification and the snapshot

Serve classifies MCP callers against the deployment and admin secret it
resolved and loaded at start, and reads the `topics.yaml` snapshot it
took at start, so an edit to `connectors.yaml`, `visibility.yaml`, the
secrets file or `topics.yaml` reaches Topic calls at the next start. A
one-shot CLI call resolves the deployment and loads the secret and
`topics.yaml` on every call (§1, §7). Both give the same outcome for the
same state; the difference is when a change is seen.

### Availability

Serve builds the eleven Topic closures beside the query closure with the
store, the start-time deployment, the Topics snapshot and the database probe.
Search also receives the runtime's raw embedder and embedder probe; core
consults them only for semantic and hybrid, after validation (§25).
It never attaches the message
availability gate, the ingest gate or the embedder gate (§4). With the
database probe down every Topic call gets exactly `database unavailable`;
only semantic and hybrid search consult an additional probe. Topic data is in the same database but no
message-side condition bears on it: a model upgrade in progress, a down
chunker or a missing ingest source says nothing about whether a bot's
Topics can be read, and refusing on one would take away a read that is
safe. The database probe is the shared signal that Topic work cannot be answered.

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
   they fit the same limits (§19, Inline or deferred) and else stay marked, for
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
  ([Conditional outcomes and replacement](#background-embedding-store-apis)).
  Abandonment records the stage abandoned, deletes a created
  staged Topic's key rows (so its key is free) and records that Topic deleted,
  and clears the lease. An add stage's value rows stay, without effect: they are
  never live and never counted. A remove or merge stage's marks stay too, and
  are not in force (§11): its values remain live. An alias add stage left
  nothing behind. No write depends on a sweep to find an
  expired lease; serve's expired-lease sweep (§20, The expired-lease sweep)
  abandons the ones no write meets.
- **Release.** A refusal, a failure, or a caller that goes away abandons the
  stage the same way and releases the lease at once, on a short context
  detached from the call's own. "The caller goes away" is the call's context
  being cancelled: an MCP call cancelled, a session closed, serve shutting
  down, or the call's HTTP request ending before its result is written (§8,
  The request-end tie). A killed one-shot CLI process is not seen; its lease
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

`RECALL_TOPIC_LEASE_TTL_MS` replaces the lease period, and with it the renewal
interval, so a test can expire a lease in milliseconds.
`RECALL_TOPIC_PAUSE_BEFORE_PUBLISH` names a file; any staged write
that has finished its staging (an alias add has none) holds before its publish,
renewing its lease, until the file exists,
its call ends or the lease is lost, so a test can observe a written, unpublished
stage. Both are read where the write runs and are documented for operators in
[setup.md](../operator/setup.md#test-seams).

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

**Owner scoping is structural.** Topic value and index statements take the owner's
internal number and apply it in the same statement as any match, count or
`LIMIT`, never as a filter after the read. The number is resolved from the
identity by one lookup, is never exposed in a response, cursor or error, and
names the owner's indexes. The identity is only ever a statement argument, so no
error text holds it. Foreground owner-data reads and writes never span owners,
except admin's two cross-owner reads (the owners listing and status's totals,
§18). Background ordinary-work and backlog selection, the phase-end check,
the vector-pass batches, and the clean-up and expired-lease sweeps are also
sanctioned cross-owner reads. Vector passes use bounded primary-key ranges
under their write transaction; selection and phase checking compose
owner-qualified value passes in one snapshot (§14), never an unqualified cross-owner value
index. The embedding-state record, batch-spacing record and key-version counter
are service-wide bookkeeping shared across owners. KNN binds the resolved
owner identity as its vector partition. Vector point deletes derive their
keys from owner-scoped value reads (§19), the vector passes' sanctioned
cross-owner ranges below, or compaction's transaction-local slot mappings
([Vector space](#vector-space)).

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
worker's selection, outcomes and phase-end store APIs below do. Edit and delete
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
search refusal is described in [Modes and the refusal](#modes-and-the-refusal).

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

`Runtime.StartTopicBackground` runs `worker.ReconcileTopicModel` synchronously
after routing, and after a cancel has cleared the message upgrade row. It
commits before the Topic clean-up worker and its expired-lease sweep start,
then the vector-pass worker starts in every serve, followed by the Topic
embed worker when an embedder resolved, before `upgrade.Run`. The embed
worker does not wait for the sweep to finish.
Thus the incoming model is recorded before any Topic
embedding with it, and the engine never waits for this start write.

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

Without a resolved embedder reconciliation reads and writes nothing; clean-up,
vector passes and every operation other than semantic and hybrid search still
run. Any reconciliation failure stops startup before Topic background work and the
upgrade engine start. `OpenRuntime` runs before routing and never reconciles
this record; neither does a one-shot CLI call.

The binary can reach this no-embedder path with a valid explicit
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
embedded once in the [Topic re-embed phase](#the-topic-re-embed-phase), from its
keys then. A value that already has an incoming-model vector keeps it and is
re-embedded as ordinary Topic work after the message upgrade completes. Once
that vector uses the current keys, no further incoming-model backlog embedding
is needed.

### The Topic re-embed phase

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
[gate rule 5](#admission-rules), including every single-input call split from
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
do not block phase completion. The [status counting rule](#the-count-and-subtract-method)
explains their place in phase progress.

**Failures around an upgrade.** A member failed when the upgrade starts
waits through the message upgrade, then retries with the new model at backlog
rank. A member that fails during the Topic phase stays at backlog rank and
retries only when due. These values never take an ordinary Topic work slot,
so they do not lengthen the message-search outage. Values newly added or
pending at upgrade start remain ordinary Topic work, including their failed
retries. Each applied attempt records `latest_attempt_phase` (§10, Outcome
records and durable retries).

**The end condition.** Over live values, both must hold:

- Every backlog member has a current-model vector or is failed: no value
  remains in the nonfailed backlog state.
- Every failed value's latest attempt is in the current phase number,
  including failed nonmembers and retries that are not yet due.

The phase behavior and completion conditions impose no phase-drain deadline.
The release test's
[phase-drain budget](../guides/test-writing-guide.md#topics) is independent of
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
phase becomes steady. The [reconciliation table](#the-current-topic-model)
defines these starts and the abandoned-upgrade path.

### Vector-pass store APIs

`Store.RunTopicVectorDeletionBatch` and `Store.RunTopicStaleVectorBatch` in
`internal/store/topic_passes.go` provide individual durable batches.
`worker.TopicPasses` runs them one at a time as the Topic counterpart of
`upgrade.OrphanCleanup`. `Runtime.StartTopicBackground` starts it in every
serve, with or without an embedder, after reconciliation and clean-up start
and before optional Topic embedding. Neither `OpenRuntime` nor a one-shot
CLI call starts it. The passes touch only Topic vectors, value-row vector
records and the embedding singleton, never message data.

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
discard progress through the [shared list-and-note rule](#the-current-topic-model).
The final batch finds no row beyond its progress: deletion clears the list
and only its own position, preserving the note and stale position; stale
clears the note and both positions through the shared reset, preserving the
list. With awaiting-purge at zero, clearing the note allows the usual
[partition-only KNN form](#vector-partitions-and-knn-forms).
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

### Background embedding store APIs

`internal/store/topic_embedwork.go` supplies `SelectTopicEmbedWork`,
`SelectTopicEmbedBacklog`, `CheckTopicReembedPhase` and `WriteTopicEmbedOutcomes`,
with indexed selection ranges in `topic_embedselect.go`;
`topic_embedstate.go` supplies `EndTopicReembedPhase`. They are used by the
[Topic embed worker](#the-topic-embed-worker).
The store accepts already-classified outcomes; selection and durable writes
remain separate from network calls, classification and gate admission.

**States and selection.** States come from the value row, its effective Topic
and the current Topic model. Status and selection share the pending, failed,
awaiting-re-embedding and [derived-backlog](#the-derived-backlog) predicates and the liveness rule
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
[row budget and vector cap](#13-the-row-budget) and
[batch-spacing rule](#15-batch-spacing). It checks every affected owner's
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

### The Topic embed worker

`internal/worker/topic_embed.go` runs one serial processing loop and an
independent [phase checker](#the-topic-re-embed-phase) per serve with a resolved
embedder. `Runtime.StartTopicBackground` starts them after routing, synchronous
model reconciliation and clean-up startup, using the runtime's store, local
embedder, shared gate and log sink. `OpenRuntime` starts none of this work.
Shutdown cancels gate waits, embeds, probes and clock waits, joins both loops,
then unsubscribes its wake signal before the store closes. The one-shot CLI
never embeds values. Without a resolved embedder there is no embed worker:
new values stay pending, reconciliation leaves the state record untouched,
semantic and hybrid searches refuse at tier 6, and clean-up still runs.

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
its selected Topic work or backlog rank through [the gate](#the-embedder-gate),
with `core.WithNoTruncation`.
No truncated embedding is stored. Values and keys go only to serve's resolved
local embedder. The worker trusts the selection's recorded current Topic model
and does not compare it with the embedder's reported model; startup's
[model reconciliation](#the-current-topic-model) owns that choice, including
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
After the [stale-vector pass](#vector-pass-store-apis) clears the note,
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
that scan. [Vector-space clean-up](#vector-space) bounds the retained chunks;
its outstanding-work verdict is separate from the awaiting-purge count and
never selects the KNN form. The 1 s search target (§26) does not guarantee
latency for an arbitrary number of deep-read statements. Measured results
belong only in the external run record.

## 11. Liveness

Every read, count, check and result covers live Topics and live values only, and
decides liveness in one place, `internal/store/topic_live.go`, in a set form (a
predicate for statements that filter rows) and a row form (for a caller that
holds a row), which a test pins equal over every combination of stage state,
marks and Topic state.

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
  placement are shared by reads, lookups, counts and clean-up discovery; a live
  merged-in value is never eligible for purge. Placement is one level deep (§23).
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
- The value-index statistics are the one exception: bm25 counts every row in the
  index, live or not, so search scores can shift while staged or purge-pending
  rows exist (§21).
- The usage counters change only in visible commits (a single-transaction
  add's commit, a remove's, a delete's, a merge's and a publish) and always equal the totals
  recomputed from live rows. Remove and delete are in §19.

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

Every Topic transaction changes at most 1,000 rows (`TopicRowBudget`) in total
across the value table, the owner's value lexical index and the vector table.
The rows outside the budget are the bookkeeping rows, named by a closed set in
the transaction wrapper (the owner record, at most two Topic records, the stage
and lease records, the embedding state, the batch-spacing record, the key rows
of at most two Topics and the owner-index creation), and the key documents, the
only rows of the owner's key index. The constants are in
`internal/store/topic_txrecord.go`, the one place the figures are defined.

**Why.** SQLite has one write lock, and a message query writes its query-log row
synchronously, so a Topic transaction that held the lock for long would delay
message search. Bounding the rows is designed to keep every hold within
250 ms (`TopicHoldLimit`), checked at the 25,000-value scale by the
[release check](#26-performance-targets). This remains a design target until
an authorized real run records its result. Every accepted add fits the row
budget because a value costs two budgeted rows and the supplied-item limit
is 500; a read-bound fallback can still require staging (§9).

**Vectors.** Vector rows are deleted only by primary key, so a transaction
removes at most 250 vectors that exist, and a visible commit at most 64 (the
inline vector limit, §19) because it does the rest of its write in the same
transaction. Purge and physical merge batches use a smaller
[operating allowance](#batches) to leave write-lock headroom. Compaction has
an independent ceiling of 64 moved vectors per batch. A chunk deletion's two
shadow rows count as vector-table rows toward the row budget. A single add
never writes a vector.

**The wrapper.** Topic writes use the transaction wrapper, except the flip's
singleton write described below. Each wrapped statement declares its table
class (value table, the owner's
value index, the owner's key index, the vector table or bookkeeping), its kind
and the rows it changed. The wrapper enforces the budget as a backstop: a
statement that takes a transaction past it fails with `ErrTopicRowBudget` and the
transaction rolls back. The error maps to an error tier and is never control
flow; code sizes its batches so it never fires. The flip's conditional phase
start belongs to the message transaction's commit boundary, so it opens no
Topic transaction and emits no `TopicTxStats`. It can change only the embedding
singleton, with no value, index or vector work; its atomicity is verified with
the active-model and upgrade-row changes together.

**The transaction record.** Each wrapped write transaction yields exactly one
record, a rolled-back one included, except a successful embedding-state
reconciliation that needs no write emits none. A record holds the transaction's kind, every
statement
in order with its class, kind and rows, the value rows it read, when it began
(the lock taken) and ended (commit or rollback), the lock hold, whether it
committed, whether it performs physical merge work (`MergeWork`), whether it was
an early spacing attempt (§15) and, for a batch, the
end it wrote into the batch-spacing record. Every field is a number, a time, a
boolean or a member of a closed enumeration, so no key, value, owner or cursor text can leak
through it. Tests prove the row budget, the vector cap and the spacing from
the record, never from counts they compute themselves. Untagged tests record
the hold, with the narrow 250 ms assertion for served pass restart
`worker_write` records defined in the
[Topics test conventions](../guides/test-writing-guide.md#topics).
The release check (§26) asserts the absolute hold ceiling under the full
real-model workload.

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
and the partition's newest chunk id. Tests require exactly one chunk for a
deletion that changes data, zero valid slots and a source other than the
newest. The `compaction_batch` record carries the actual source chunk id and
the partition's pre-batch slots and valid-vector count; tests require the
strict compaction threshold and at most 64 point-deleted vectors, retaining
the ordinary row-budget, vector-cap and spacing checks. The shared checks and
helper names are in the [Topics test conventions](../guides/test-writing-guide.md#topics).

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
(§21, The read bound; §25). Indexed owner-scoped background read-only checks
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
reads a whole Topic. The one known limit of this design is in §9, When an add is
staged. A single-transaction merge's source rows and collapse probes share one
counter (§23); its staged form separates the scans into bounded snapshots and
continues even one collision bucket across them (§9, The staged merge).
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

A Topic batch transaction changes nothing unless at least 150 ms (`TopicBatchSpacing`) has
passed since the previous one, in any process, ended. Each batch records its end
in the one batch-spacing record as its last write, just before commit. One record
serves every owner, so one owner's batches can delay another's by the spacing.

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
use the same spacing ([Vector-pass store APIs](#vector-pass-store-apis)).

**Scope.** Single-transaction writes (visible commits that are not batches),
lease releases, embedding-state reconciliations, seeding and background
read-only selection and phase checks are not spaced
and never wait for spacing. The transaction runner
sends exactly the batch kinds through the spacing runner, so a batch kind cannot
run unspaced. Every time comes from the store's clock and every wait goes through
its sleep seam, which a test replaces beside the clock.

## 16. How it is verified

The six-write state contract is checked in the shared core, CLI/MCP and
acceptance suites using exact key sets and state-only outcome builders in
`testkit/`. `testkit/topic_retry_fixture.go` supplies every operation and
intervening-state cases. `cmd/recall/mcpstdio_retry_test.go` checks unchanged
actual arguments and declaration, one retry, exhaustion without a third
attempt, and no retries on ordinary refusal or cancellation.
`test/acceptance/topics_retry_test.go` uses the real bridge, recording proxy
and owned serve restarts with observed pre-commit and post-commit boundaries,
then checks exact durable values, key order and usage before any repeat can
repair state. Current-key reassertion and reassignment, merge confirmation
through all three source-retirement states, owner/admin isolation and
concurrency retain their independent state oracles. The owned commit controls
are never enabled for performance measurements; a `state_confirmation`
acknowledgement cannot establish a mutation commit. Fixture/control interfaces
and review requirements are in the [test conventions](../guides/test-writing-guide.md#topics)
and [testkit package documentation](../../testkit/doc.go).

`internal/store/topics_test.go` covers vector-space batches through churn,
removals, emptied owners and models, stale discovery, concurrent replacements,
rollback, message-shadow isolation and free-page reuse. Exact vector bytes,
KNN results and consistency are checked after each batch; the independent
raw layout and copy pins are in `internal/store/vec_test.go`
([Vector space](#vector-space)). `internal/worker/topic_cleanup_test.go`
covers mixed row/vector completion and fairness, both holds while the sweep
progresses, idle discovery on the worker clock, a new worker resuming
compaction and one write-lock timeout with fixed logging and retry. Runtime
and served hold observations include both vector-space batch kinds. The
combined read-only clean-up waits and shared transaction checks are described
in the [Topics test conventions](../guides/test-writing-guide.md#topics).

`internal/store/topic_passes_test.go` covers both store passes, phase guards,
end writes, bounded records, rollback, current-vector protection and read-only
support readers. Its partial-row regressions use real model transitions,
exact actual deletion totals across variable bounded batches and a real store
close/reopen between batches.
Early and late obsolete records, failed and nonfailed outcomes, later-row
ordering, current-vector bytes, live reads and zero missing records are
checked at every boundary. Sparse and absent model lists exercise indexed
membership filtering and progress after the elapsed-work guard. Production
plan assertions pin the value-number range, existing-key range and set clear.
These tests cover store primitives;
worker scheduling is separate.

`internal/worker/topic_passes_test.go` covers the running loops, hold and
phase guards, phase-end discovery, alternation on failure, real store reopen
and progress discard, partial rows with zero completed rows, current-vector
protection in both orders of an embed race, cleanup interleaving and shared
spacing. Worker-clock tests cover idle waits, fixed count-only logs and
deduplicated failures; cancellation and stop tests prove joining.
`internal/serve/runtime_topic_passes_test.go` covers reconciliation ordering,
normal and cancelled starts, no-embedder startup, upgrade/resume holds, no
pass from `OpenRuntime` and joining before store close. The
[Topics test conventions](../guides/test-writing-guide.md#topics) catalogue
the read-only pass helpers and the approved test-placement deviations.

`internal/store/topics_test.go` tests embedding work order, eligibility,
effective merge placement, conditional mixed outcomes, atomic replacement,
durable retries and the key-version seeder. A compilation-count regression
requires one guard-read preparation and one vector-insert preparation per
successful batch, while checking row accounting and each vector's bytes.
It proves the owner-qualified read exception for ordinary/backlog selection
and phase checking with exact
raw-entry counts, removed-row prefixes, a writer committing while each
snapshot stays open and a held owner lease. Phase tests cover both blockers
at entry 1,001, the all-removed case and a stale phase-number guard.
Lease regressions verify three separate one-owner cleanup transitions before
one atomic mixed commit, unaffected unrelated owners, held-owner waiting and
cancellation, lease changes before cleanup and guard rechecks after cleanup.
`testkit/topic_txlog_test.go` rejects invalid read-only records while retaining
all write checks; `internal/store/schema_plan_test.go` pins the production
selection/outcome, phase-check and phase-end SQL, migration 017's index and
migrations 018–020's guarded disjoint ranges without temporary sorts or
materialization. The plan helper rejects every real value-table `SCAN`, even
through a partial or covering index. Regression checks preserve the canonical
earlier `ORDER BY` sort profiles, exercise sparse state/model paths with VM
full-scan and sort counters, and cover the 018-to-019 upgrade's row preservation
and idempotence, plus migration 020's additive index and idempotence. Upgrade
selection regressions assert exact raw counts at early, middle and late
completed prefixes in both model-name directions, and disjoint model probes
across NULL, old and new first-outcome groups. Status cases cover counts with
no current model as well as current and other models. The
[Topics test conventions](../guides/test-writing-guide.md#topics) describe
fixtures, placement and the explicitly requested performance regression.

`internal/worker/topic_embed_test.go` covers classification, bounded batches,
ordered splitting, no truncation, outage probes and both clocks, conditional
write races, gate completion and progress, wakeups, polling and lifecycle.
Key-change cases cover final-key coalescing, alias and merge races, retained
old vectors, refusal and clock-driven retry, removal and deletion, upgrade
suspension, phase priority and mixed-tier bounds. Backlog cases cover current
keys/model, input and byte limits, split-kind
preservation, priority withdrawal, actual failed outcomes and durable retries,
restart and superseding starts. A fake-backend regression completes three old
backlog batches with foreground arrivals during each and ends the phase while
foreground work remains pending. Real-backend backlog progress and timing
still require the complete authorized release gate. Worker-clock checks cover
the independent 10-second checker while processing is blocked or unavailable,
guarded spaced state-only end and shutdown joining both loops.
`internal/worker/topic_backlog_measure_test.go` provides an opt-in full-size
fixed-latency fake measurement through real worker rounds, vector replacement,
the shared gate and real clocks. Its seeded progress windows and complete
drain modes have different evidentiary scope; the
[Topics test conventions](../guides/test-writing-guide.md#topics) describe
their use and the inference floor.
`internal/worker/embed_worker_test.go` checks actual concurrent no-op item
producers alongside Topic progress and the message wait bound.
`internal/store/topics_test.go` checks visible-commit-only notifications,
coalescing, independent subscribers and safe unsubscribe.
`internal/serve/runtime_topic_embed_test.go` checks real resolved TEI wiring,
reconciliation ordering, the no-embedder route, no startup from `OpenRuntime`
alone and cancellation/join before close, including backlog processing and the
independent phase checker. Served search, status, isolation,
logging, bulk and privacy fixtures wait for worker outcomes; stale-key and
upgrade backlog counts remain separate from pending drain.

Store and core semantic/hybrid tests (§25) use `testkit/topic_vectors.go`'s
recorded current-model seeds where a specific vector state is required.
The seeder resolves live values through the
store's shared liveness and visible placement, including abandoned stage marks
and outstanding merged sources. Recorded vectors for live merged-in values
carry the survivor's key version, matching their embedding text.
`internal/store/topics_test.go` covers both KNN
forms, exact deep and tied cuts, snapshot consistency and awaiting-purge upkeep
after every transaction, the stale-vector note's IN-set choice and exclusion
of unrecorded vectors, and listed-model deletes at inline and purge boundaries.
`internal/core/status_scoping_test.go` checks audience and phase-object
presence, with a nonzero store-to-wire mapping.
`internal/store/topics_test.go` owns the count partitions, incoming-model
vectors, failed and non-live corrections, old-key overlap, read-only and
context behavior, and independence from vec0. The status plan test references
the production aggregate SQL and requires its covering model/outcome ranges
and sparse correction indexes.
Core's search, error, identity, staging, isolation and
query-log tables cover ranking, fusion, optional counts, cursors and refusals
with explicitly supplied embedding inputs. Surface coverage includes:

- `cmd/recall/topic_search_test.go`: lazy resolution, semantic/hybrid count
  lines before the trailer (empty pages included), lexical omission, JSON
  parity and no invocation rows for tier 6 or whole-query refusals.
- `internal/serve/embedder_availability_test.go`: resident and one-shot
  providers keep status operational and semantic/hybrid Topic and message
  searches successful with inference delayed beyond the default availability
  deadline. Request counts prove status submits no inference and each search
  submits only its query embedding; metadata outage and recovery exercise the
  same providers. `internal/embed/tei/client_test.go` pins metadata validation,
  health's metadata-only wire request and startup's dimension-measuring probe.
- `cmd/recall/serve_startup_scale_test.go`: comparative real-HTTP startup
  coverage for a small control, many Topics under one owner and many owners,
  including a steady restart, model records, logical data and per-owner indexes.
  The [test writing guide](../guides/test-writing-guide.md#startup-schema-scaling)
  describes its timing exception and opt-in repeated measurements.
- `test/acceptance/topics_search_test.go`: seeded within/across ranking,
  any-word hybrid, cross-surface cursor chains, per-page counts, unseeded
  pages, whole-input rejection and singleton `truncate: false` wire calls
  outside the embedder gate.
- `test/acceptance/topics_bulk_test.go`: deferred remove/delete and merge
  state results, exact semantic results and scores before and after clean-up, and
  persisted counts checked against independent recomputation.
- `test/acceptance/topics_embedding_test.go`: worker-produced semantic/hybrid
  membership and exact cross-owner scores, drain to admin pending zero,
  standalone CLI adds making no embed call, and both add surfaces returning
  with immediate lexical matches while an actual fake embed call is paused.
  Immediate whole-input refusals show failed, never pending, in admin status
  and contribute to the owner's not-yet-searchable count. Real HTTP client
  calls to fake TEI prove `truncate: false` on a refused mixed batch and its
  split singles, preserving ordinary mates and the failed value's lexical
  hybrid match. The eleven-operation embedder-down table retains no lexical
  fallback, pending rather than failed during an outage, automatic recovery,
  and a running binary with no resolved embedder or Topic reconciliation.
  A served message upgrade, resume, flip and cancel exercise both surfaces:
  new and pre-upgrade pending values gain incoming-model vectors while old
  embedded and failed backlog values receive no attempt. The recorded Topic
  admission occurs between message batches; message progress and reasons
  remain message-only. The flip checks phase start, not backlog processing.
- `test/acceptance/embed_gate_test.go`: an actual served message backfill
  alongside multiple Topic work batches, with all five fairness checks in
  `GateTopicChecks` and the separate `GateTopicInputViolations` input-cap
  check. The no-Topic transparency case remains separate.
- `test/acceptance/topics_upgrade_test.go`: whole served phase lifecycle,
  caller-scoped progress, Topic calls and current-model search, gate sharing,
  restart and superseding upgrades. Its separate failed-retry case keeps the
  phase open until the required incoming-model attempt succeeds. The
  [Topics test conventions](../guides/test-writing-guide.md#topics) define
  observable waits and the one served backoff exception.
- `test/acceptance/topics_passes_test.go`: one served model A-to-B upgrade
  through phase end, a confirmed kill during an unfinished deletion pass and
  normal restart from durable progress. Both surfaces return the same
  current-model search page during and after deletion; final vector and
  missing-record counts prove completion. Every launched process records
  its transactions for the strict budget and spacing checks. Its restart
  diagnostics and explicitly requested worker-hold assertion follow the
  [Topics test conventions](../guides/test-writing-guide.md#topics).
- `test/acceptance/topics_release_test.go`: real-backend acceptance assertions
  for new-value freshness with seven owners, idle or during a 50,000-item
  message backfill, and display-key semantic ranking with every target value
  ahead of any unrelated control, plus a fake-to-real upgrade on one test-owned
  state directory with additions during message upgrade and the Topic phase.
  Key-change cases assert alias-only ranking on 250 values and both original
  keys after a 500-value merge, idle and during the same message backfill.
  A separate run starts with 20,000 values awaiting across seven owners and
  asserts new-value freshness, gate alternation, the 32-input cap and the
  one-Topic-batch message wait bound. Semantic and hybrid completions qualify
  only during observed awaiting and actual message work; terminal drain
  straddlers remain recorded without counting as overlap. Complete gate and
  transaction logs correlate every Topic batch, including the final batch
  through joined quiescence, with worker outcomes and vector inserts to check
  query exclusion. The fake-to-real upgrade retains its original population
  and also checks a separate owner's pre-upgrade alias ranking after phase end.
  The shared release fixtures, helper catalogue and measured
  window rules are in the [test writing guide](../guides/test-writing-guide.md#topics).
  These assertions retain the declared 60/120-second freshness targets;
  compilation and vetting provide no real-backend measurement. Successful
  validation of the current implementation's freshness, ranking, write-lock
  holds and release wall time under the complete real-model release workload
  remains pending. Measurements and run history belong only in external run
  records.
- The shared identity, admin, parity, liveness, isolation, query-log and
  never-exposed tables cover semantic and hybrid, counts and scores included.
  Query text remains allowed only in the query log's designated field;
  values, declarations and cursors never enter those logs.

Alias add and alias remove join the shared acceptance tables below: identity,
parity, caps, bulk, admin, keys and values, pagination, isolation, query logging and the
never-exposed sweep. Their rows cover owner targeting and refusals, exact
storage deltas and lowered caps, file and standard-input forms, unrepaired
bytes, durability and separation from message search. Pagination checks a get
chain after its starting key is removed and reused, and list chains after a
display-key promotion. Bulk checks staged alias adds under a held lease,
reads seeing only published keys, another owner's writes proceeding, killed
or disconnected calls and lease release. Alias rows also join the CLI and MCP
rejection tests, tool-list and dependency checks, panic recovery and Topic
write request-end and bridge-retry tables.

Merge joins the same shared tables, including lowered caps, owner isolation,
admin targeting, cursor chains, raw-byte parity and message-search invariance.
Its surface-specific coverage is:

- **[`cmd/recall/topic_merge_test.go`](../../cmd/recall/topic_merge_test.go)**:
  positional presence and the two-argument maximum, flag binding, fixed parse
  texts, table and exact JSON rendering, and shared help.
- **[`internal/mcp/topics_merge_test.go`](../../internal/mcp/topics_merge_test.go)**:
  the types-only schema, shared description, unrepaired string bytes, presence
  flags, bare errors, exact result encoding and required dependency. Merge also
  joins the registration, rejection, panic, request-end and bridge retry
  tables, with serve's closure checked against the database probe alone.
- **[`test/acceptance/topics_aliases_merge_test.go`](../../test/acceptance/topics_aliases_merge_test.go)**:
  the merge demo, former-source keys, both arguments addressing aliases,
  unchanged snapshots for no-op outcomes, and concurrent merge versus each
  mutation family. The concurrency oracle compares results and state with both
  serial orders, then checks usage against storage and absence of orphan rows
  through `testkit.CheckTopicConsistency`.
- **[`test/acceptance/topics_caps_test.go`](../../test/acceptance/topics_caps_test.go)**:
  the shared `TopicMergeBoundScenario`'s refused and accepted boundaries, each
  lowered cap, and immediate capacity release.
- **[`test/acceptance/topics_bulk_test.go`](../../test/acceptance/topics_bulk_test.go)**:
  source-count threshold and read-bound routes, held and killed stages, waiting
  writes, and a later CLI-only merge completing an earlier move. Held-clean-up
  reads (whole get chains, list, usage, status and lexical match sets) are
  compared with the same reads after clean-up; results are final on return.
- **[`testkit/topicrunner.go`](../../testkit/topicrunner.go)**:
  `TopicOpMerge`, `IntoKey` and `FromKey`, and the decoded `Merge` result;
  [`testkit/topics_fixture.go`](../../testkit/topics_fixture.go) and
  [`testkit/topic_merge_fixture.go`](../../testkit/topic_merge_fixture.go)
  hold the shared bound scenario, seeds, lowered caps, demo keys and raw cases.

- **`cmd/recall/topic_alias_test.go`**: both bindings' input forms and
  splitting, streaming past the per-call limit, unreadable-file order, parse
  texts, table and JSON rendering, shared help and the command inventory.
- **`internal/mcp/topics_alias_test.go`**: both tools' schemas and descriptions,
  schema refusal order, unrepaired scalar and array decoding, rendering,
  required closures and caller-header handling, including the HTTP path.
- **`test/acceptance/topics_aliases_merge_test.go`**: any key addressing the
  Topic, folded matching, key order and display-key promotion, the CLI demo,
  immediate lexical matching, equal aliases under separate owners, and
  competing alias adds or an add racing an alias add.
- **`testkit/topicrunner.go`**: both alias operations share the surface
  runners, with `Aliases` and `AliasInput` and decoded `AliasAdd` and
  `AliasRemove` results. Fixtures, raw-input builders and held-call collection
  are documented in the [test writing guide](../guides/test-writing-guide.md#topics).

- **`internal/core/topics_identity_test.go`**: every deployment
  state against the whole caller roster (`testkit.CallerRosterEntry`'s
  Topic expectation), on both core forms; that message-visibility
  settings change no outcome; that admin needs a present secret; no
  caching and a retired owner; the targeting table; and the one refusal
  text for every cause.
- **`internal/core/topics_errors_test.go`**: the catalogue, the tier
  rows, that a pair of errors reports the earlier tier, and that no
  error text holds submitted text.
- **`internal/core/topics_ops_test.go`**: the add's outcomes, exact-byte
  distinctness, key resolution by folded form and owner scoping; the usage
  result's shape and limits, an owner reading only its own figures, an unknown owner
  reading as zeros, `intent` having no effect, message availability
  never refusing usage, and the state-directory form reading only; and get, list and
  owners (page shapes, order, paging and budget, cursor chains, the encoder's
  literal text).
- **`internal/core/topics_describe_test.go`**: the descriptions and
  group help.
- **`internal/core/topics_input_test.go`**, **`topics_input_internal_test.go`**:
  the value accumulator, which both surfaces feed: chunk splits and whole
  items give the same facts and positions, byte and supplied-item totals stay
  exact, every item is validated beyond either bound, and nothing is retained
  past either limit. 500/501 cases include duplicates, missing targets,
  byte-before-count and count-before-size/embedding precedence.
- **`internal/core/cursor_test.go`**: each Topic cursor's round trip, every other
  decoder refusing it, the binding rules and the unchanged message cursors; the
  `topic_search` rows hold the frozen mode, text and scope and the score's
  exact bits.
- **`internal/core/topics_search_test.go`**: search in core (§21): matching
  cases, tokenless queries, scores equal to message lexical search's, the score
  additive over the key document, the total order, `found` and the result
  shape, chains resuming strictly after the cursor's place, a Topic deleted
  mid-chain, and the default budget and a spent-budget cursor.
- **`internal/store/topic_lexical_test.go`**, **`topic_tokenizer_test.go`**: the
  lexical read: owner scoping, scope by number, all-words and any-word
  matching, tokenless words, depth and order, the statistics, reads changing
  nothing, the state-directory form matching an open store, a scale guard and a
  cancelled context leaving later searches working; and the tokenizer check
  healing a lost connection.
- **`internal/core/topics_staging_test.go`**: permitted read-bound add, remove
  and alias-add mutations, matched against inline results; refusals under the
  lease, a paused stage that
  reads never wait for, the owner's other write waiting while another owner
  never does, renewal through a long hold, a lost lease, and cancellation
  releasing the lease at once.
- **`internal/store/topics_test.go`**, **`topic_lease_test.go`**,
  **`topic_live_test.go`**: the store's staging, publish and lease primitives,
  waiting, abandonment and the clock rules, and the liveness of staged rows;
  `topics_test.go` also holds the get, list and owners page reads (keysets, the
  extra row, owner scoping, staged rows invisible) and
  `schema_plan_test.go` their plans; `topics_test.go` also holds the status
  figures (§18): owner scoping, staged, removed and collapsed values never
  counted, the pending, failed and awaiting states, and the statements' plans.
- **Merge cases in `internal/store/topics_test.go` and core's shared tables**
  (`topics_ops_test.go`, `topics_errors_test.go`, `topics_identity_test.go`,
  `topics_isolation_test.go`, `topics_staging_test.go`, `topics_search_test.go`):
  collapse and key order, reserved positions including gaps, cap independence,
  no-op and refusal atomicity, the shared source/probe bound, count re-check,
  earlier-move completion, deferred get/list/lexical/status and lookup
  invariance, active marks, finished-stage detachment, empty-source retirement
  and restart/resume. Staged cases cover whole-result equivalence across the
  source-count and read-bound routes, stage-state liveness, mark batches, atomic publish,
  physical inline versus deferred placement, collision-bucket and largest-value
  continuation, earlier moves under renewal, waiting writes, lost leases and
  cancellation. `schema_plan_test.go` pins the merge source, continued hash
  probe and merged-into discovery access paths. `testkit/topic_txlog_test.go` accepts
  only the qualified physical-merge UPDATE/DELETE pair, rejects other repeated
  forms and checks the merge-work marker's log round trip.
- **Merge clean-up cases in `internal/store/topics_test.go` and
  `internal/worker/topic_cleanup_test.go`**: every kind drains and replays
  idempotently across owners; multibatch moves and foreground/background
  interleaving preserve reads, value numbers and embedding facts. Cases cover
  stale handles, staging and leased-stage protection, reference-safe record
  retirement, pause and upgrade holds, and restart from partial progress with
  no embedder. Global and owner-scoped read-only testkit waits prove drain.
- **`internal/store/topic_purge_test.go`**: linked-runtime production-SQL checks
  that live merged-source growth leaves discovery and candidate VM work fixed,
  protected candidates and duplicates count against the read bound, and
  rechecked discovery seeds drain work behind a protected prefix. Stale seeds,
  sparse finished-stage candidates, deleted or missing owner-scoped targets,
  active marks, read invariance and single deletion of duplicate candidates
  are covered. Remove-mark and stage-reference clearing also have bounded raw
  candidate, protected-prefix, stale-seed and VM-work regressions.
  `schema_plan_test.go` requires indexed branches and bounded streaming
  (a coroutine for purge; mark clearing can flatten as `UNION ALL`),
  primary-key set updates, and rejects true table scans despite reused aliases.
- **`internal/store/topic_remove_test.go`**: the remove and delete visible
  commits against the transaction record: inline deletion exactly at the row
  budget and none one value over, marks otherwise, the last value deleting the
  Topic, a delete far over every limit still being one transaction, the read
  bound rolling a remove back as must-stage while a delete leaves its rows,
  exact-bytes matching over a hash-collision set, removed values and a deleted
  Topic vanishing from every read, and malformed requests being programmer
  errors. The remove and delete rows of `core`'s shared tables
  (`topics_ops_test.go`, `topics_errors_test.go`, `topics_identity_test.go`,
  `topics_staging_test.go` and the core isolation script) cover results per
  position, the tier order, the roster and the lease wait.
- **`internal/store/topic_read_test.go`**: owner scoping, the usage
  statement's plan, the one snapshot, the read-only form against an
  absent, pre-015 and unreadable database, and that errors never hold
  the owner.
- **`internal/core/topics_isolation_test.go`**: the isolation script
  (`testkit/topic_isolation_script.go`) in process: bot A's responses, its
  status owner block included, are the same whatever bot B holds.
- **`internal/core/status_scoping_test.go`**: the status Topic block for every
  audience (owner, admin under a config error too, refused, undeclared, open
  mode, an owner without `visibility.yaml`), and a read that fails, overruns
  the probe deadline or panics omitting the block while status answers, through
  the core seam `SetTopicsStatusHook`.
- **`cmd/recall/topic_test.go`**: add's positionals, `--values-file` and
  standard input, NUL splitting and the add table; the table and `--json` renderings, the
  errors on stderr with nothing on stdout, the fixed parse texts, the
  group help and the absent disabled-mode warning.
- **`cmd/recall/topic_read_test.go`**: the `get`, `list` and `owners`
  bindings: the three tables and `--json`, the paging flags counting as
  supplied whenever given (an empty `--cursor` included), the tier-1
  invalid-value text for an integer past 64 bits and the largest value
  accepted, the positional rules, and the help being the tool description.
- **`cmd/recall/topic_remove_test.go`**: the `remove` and `delete` bindings:
  remove's input forms (positionals, `--values-file`, standard input, NUL
  contents) feeding the same accumulator as add, the per-call limit counted to
  the true total, the unreadable-file text `topic remove: --values-file: cannot
  read the input` and its place in the pre-tier-2 order, the parse and
  positional texts of both commands, and their tables and `--json`.
- **`cmd/recall/topic_search_test.go`**: the `search` binding: the within-Topic
  and across-Topics tables and `--json`, a missing Topic being a result, the
  budget and the continuation, edge results given to the renderer, the flags and
  the optional positional (each counting as supplied whenever given), the help
  being the tool description, and the search rows of the Topic rejection
  keep-rule.
- **`cmd/recall/topic_order_test.go`**: the pre-tier-2 order (the first
  error wins, an unreadable `--values-file` included), that an edit to `topics.yaml` shows on the next call, and
  the state directory's effects with logging off (latch unset, no database
  created, existing data unchanged).
- **`cmd/recall/rejection_topic_test.go`**: the Topic keep-rule's rows
  for tier-1 rejections and that later errors and successes write none.
- **`cmd/recall/secrets_readers_test.go`**: the Topic commands as secrets
  readers in a connector deployment and under a config error, and as
  non-readers in open mode.
- **`internal/mcp/topics_add_test.go`**: `recall_topic_add`'s schema and
  description, the array-of-strings decoding byte for byte, the wrong-type
  text for `values`, success JSON, and the caller header over HTTP.
- **`internal/mcp/topics_remove_test.go`**: `recall_topic_remove` and
  `recall_topic_delete`: the advertised schemas and descriptions (core's,
  byte for byte), the schema error texts, raw decoding, `values` feeding the
  accumulator in order, bare rendering with the structured content built from
  core's bytes, a Deps without either closure refused at construction, the
  caller taken from the header and never an argument, and raw bytes surviving
  the HTTP path. The Topic write set (add, remove, delete, alias add, alias
  remove and merge: cancelled when the request ends, retried once after a
  connection-level failure) is
  held by `requestend_test.go`
  and `cmd/recall/mcpstdio_retry_test.go`.
- **`internal/mcp/topics_read_test.go`**: `recall_topic_get`, `_list` and
  `_owners`: the advertised schemas and descriptions, the integer schema texts
  (wrong type, fraction, exponent, out of range), the extreme `int64` values
  reaching the closure exactly, raw decoding of `key`, `cursor`, `owner` and
  `intent`, and the rendering: text equal to core's encoding with `<`, `>` and
  `&` literal, and structured content built from those bytes; the search rows
  there hold `recall_topic_search`'s schema and description, its raw decoding of
  `text`, `key` and `mode`, and the closure's request.
- **`internal/mcp/topics_schema_test.go`** and the `internal/mcp`
  registration, enforcement, recording and panic tests: the advertised
  schema and description, the schema texts and their choice order, the
  raw decoding byte for byte, bare rendering, the redacted `mcp_schema`
  rows and the absent `mcp_handler` rows, the tool list's order and the
  panic guard; search's rows are in the same tests, and `requestend_test.go`
  and `cmd/recall/mcpstdio_retry_test.go` hold that search is not a Topic write
  tool (not cancelled at request end, retried by the bridge).
- **`cmd/recall/serve_topic_closure_test.go`**: serve's closures, the remove,
  delete, merge and four read closures included, over a real store with the
  database probe bound; search also checks its embedder probe and nil
  embedder, with database-down taking priority. The stdio bridge's tool list is in
  `cmd/recall/mcpstdio_protocol_test.go`.
- **`test/acceptance/topics_identity_test.go`**: the caller roster on the
  real binary and the served tool, in an enforced deployment and in every
  other state; that every refusal cause returns the same bytes; that
  message-visibility settings change no outcome; the admin secret as
  an owner and across a rotation; search over a seeded world for every
  accepted roster entry (a bot never reading another's Topics); and the three reads joining each roster
  entry's row (the same refusal as usage, and `admin caller required` from
  owners and from `owner` for an accepted bot); and the remove and delete rows
  inside the add roster's entries (a refused entry changes nothing, an accepted
  bot writes only its own Topics and is refused `owner`, admin needs a
  well-formed `owner`).
- **`test/acceptance/topics_parity_test.go`**: the usage figures, the
  `--help` text against the tool description and the advertised schema,
  raw owner decoding, the stdio bridge's tool list, and that Topic calls
  are served while queries are not, over serve's Streamable HTTP and the
  stdio bridge as well as the CLI; the add rows (identical results and
  errors on both surfaces, the oversize and lowered-cap refusals, and the
  flag-before-positionals order); the remove and delete rows (refusals at
  tiers 3 to 5 with one text on both surfaces, nothing changed, and the raw key
  and value bytes of MCP matching the CLI over Streamable HTTP and the bridge);
  the nineteen-tool list; and the read rows (get found, missing and a
  middle page, search, list, owners, each with an `intent`, and an unreadable
  database).
- **`test/acceptance/topics_search_test.go`**: search over the real binaries
  and the served tool, each compared across the surfaces: lexical matches, the
  `key` limiting the search, a missing Topic, the order, the tables, the text
  and mode refusals, the tier-6 refusal and the 8,000-byte limit (by effective
  mode), raw text bytes (`testkit/topic_accept_search.go`), and that a message
  corpus and Topic values never find each other.
- **`test/acceptance/topics_keys_values_test.go`**: key folding and the
  accent pair, the key and value rule texts, values kept byte for byte, invalid
  UTF-8 and unpaired surrogates over MCP matching the CLI, the input forms
  (arguments, file, standard input), the table and `--json`, durability across
  restarts, a killed serve, a connector cycle, edit and delete propagation and a
  completed model upgrade, and byte-identical message results, ranking and
  message-query log rows after Topic values gain actual worker vectors; and the
  read-back groups, where get returns every value byte for byte in add order,
  the display key is the creating add's written form, list is in folded key
  order, and a staged add shows nowhere until it publishes; and remove and
  delete: exact text from every input form, the tables as documented, the last
  value deleting the Topic, and a delete's values and bytes leaving usage; and
  the search rows: an added value found at once, and a staged add found nowhere
  during the hold and everywhere after the publish.
- **`test/acceptance/topics_caps_test.go`**: the Topic, value and storage caps
  at the cap, a lowered cap deleting nothing, lowered size caps, the caps read
  from the file only, the per-call limit with its true total and just under it
  on every transport, the embedding bound after the caps change, and concurrent
  adds never passing a cap; remove and delete over lowered caps and size caps
  (no cap text, the per-call limit alone, usage staying exact under concurrent
  adds and deletes); and get and list delivering everything, to the bot
  and to admin naming it, over caps lowered below what is stored (a read never
  checks a cap), and lexical search finding every value over the lowered caps.
- **`test/acceptance/topics_bulk_test.go`**: permitted read-bound staged adds
  across processes giving the results of inline calls on both surfaces; a
  killed CLI add leaving nothing visible and the owner's writes
  waiting until the lease expires; an MCP add whose connection drops
  abandoning its stage and releasing its lease at once; message search
  answering during a held stage; and a crash after the publish keeping every
  value. Every process records its transactions (`RECALL_TOPIC_TX_LOG`); the
  250 ms hold is recorded, not asserted. It also holds the remove rows: a
  permitted read-bound remove matching inline results on both surfaces and
  invisible until it publishes, a killed CLI remove leaving every
  value live, and the deferred rows of removes and deletes left to the next
  serve by the one-shot CLI and final while clean-up is held.
- **`test/acceptance/topics_admin_test.go`**: an admin add acting on the
  target alone and counting against its caps, an add to an unknown
  well-formed target creating the Topic under it, and admin's reads: get and
  list naming a bot give that bot's own result, owners lists the owners that
  hold a Topic in identity order, a chain continues from its cursor alone, and
  an unknown well-formed target reads as a bot with no Topics; and remove and
  delete acting on the target alone, delete reclaiming a mistyped target's
  Topics, a retired bot keeping its Topics, and no call echoing its target;
  and admin's search naming a bot giving that bot's own page, with no search
  echoing its target.
- **`test/acceptance/topics_pagination_test.go`**: the pagination contract
  of the paged reads over the real binaries, every page compared across the
  surfaces: the default page and whole chains, the largest page, budgets
  ending a chain, additions between pages, and a cursor serving only the
  caller it was issued to, and a chain over removes and deletes (a removed
  value gone from a later page, a deleted Topic not found on a get's next
  page); search chains too (page sizes, the default budget, a budget ending a
  chain, alternating surfaces, a chain following its Topic, cursor
  exclusivity) over the over-budget seed. Read populations come from
  `testkit/topic_read_fixture.go`.
- **`test/acceptance/cross_surface_cursor_test.go`**: the Topic cursors'
  hand-off between surfaces page by page in both directions (search chains
  included), their survival across a serve restart, and the Topic operations as issuers and targets in
  the operation-binding table (§17).
- **`test/acceptance/topics_isolation_test.go`**: the isolation script over
  the real binaries, its get and list chains included. It is the core
  script (`testkit.TopicIsolationBotACoreScript`), whose steps include removes
  and deletes of keys and values bot B holds too; over MCP each write step
  also waits for serve's clean-up to finish. Search chains join the script
  (`testkit.TopicIsolationBotACoreSearchScript`), with lexical words bot B's
  rows hold too; a search step waits for staged writes and clean-up first, as
  scores depend on the owner's statistics (§21). Worker-produced semantic and
  hybrid steps wait for drain before every read, and compare responses,
  counts and scores byte for byte with and without the other owner's Topics.
- **`test/acceptance/invocation_log_cli_rows_test.go`**,
  **`mcp_invocation_log_test.go`**, **`mcp_stdio_dispatch_test.go`**,
  **`mcp_stdio_test.go`** and **`secrets_never_exposed_test.go`**: the
  Topic rows of the rejection records, the bridge's no-declaration
  refusal row, the stdio dispatch and the never-exposed sweep, which
  follows each accepted read through its cursors and sweeps every token and
  its decoded payload, and sweeps the remove and delete calls' tables, errors
  and rejection rows for the values and owners they named, and likewise the
  search calls' tables, errors, cursors and rejection rows for the text and
  owners they named.
- **`testkit/topic_read_order_test.go`**: the read-order keys fold to their
  stated order and agree with the key pipeline, and the owner identities are
  well formed, distinct and bytewise ordered.
- **`testkit/topicrunner_test.go`**: the Topic runners' MCP argument
  mapping (search's `text` positional and `--key` flag included) and the
  cross-surface equivalence check.
- **`testkit/topic_accept_remove.go`**: the CLI request equivalent to each raw
  remove and delete payload, with the decoded bytes written out by hand; a
  helper file with no test of its own. The runner rows for remove and delete
  are in `testkit/topicrunner.go`
  ([test-writing guide](../guides/test-writing-guide.md#topics)).
- **`testkit/topic_accept_search.go`**: the exact argument bytes of a raw
  search (`TopicRawArgsSearch`) and the raw text cases (`TopicRawSearchCases`,
  with `TopicRawSearchCLIRequests` giving each its CLI equivalent), the
  message-corpus item of the separation test, and the shared words of the add
  and bulk values; a helper file with no test of its own. The runner rows for
  search are in `testkit/topicrunner.go`
  ([test-writing guide](../guides/test-writing-guide.md#topics)).
- **`testkit/topic_read_fixture.go`**: the populations the read suites seed
  (sizes derived from core's `DefaultK` and `MaxK`); it is a helper file and
  has no test of its own.
- **`testkit/topic_launch.go`**: every Topic process testkit launches writes
  `RECALL_TOPIC_TX_LOG`, and the launching test's cleanup checks the merged
  record against the row budget, the vector limits and the 150 ms spacing.

Usage figures are set in tests by `testkit`'s usage-only owner seed
(`testkit/topic_usage_seed.go`), which writes an owner record's
counters directly.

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
[derived backlog](#the-derived-backlog): each live member counts exactly
once among re-embedded, phase-awaiting and failed. Failure takes precedence
even with a current-model vector. A nonfailed member with an old-key
current-model vector counts as re-embedded and awaiting key re-embedding.
The phase-awaiting correction uses `topicValueBacklogStateSQL`, the same
predicate as [the phase-end check](#the-topic-re-embed-phase). The phase
figures and other admin totals share one read-only snapshot inside the
existing bounded recovering probe. This status read uses no background
read-bound exception.

The read's cost grows with the number of value rows awaiting clean-up (rows of
deleted Topics and removed values not yet purged), so serve's clean-up limits
that cost. A CLI-only deployment that deletes very large Topics without ever
running serve can push it toward the probe deadline, which then omits the block.

- **States.** The [embedding state rules](#background-embedding-store-apis)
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
- **Staged and removed values** are never counted: liveness is the rule of
  §11, not a second spelling of it.
- **Backlog members are never pending.** The [derived backlog](#the-derived-backlog)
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
[awaiting-purge count](#the-awaiting-purge-count) alongside their visible changes.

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
(§9, The staged remove).

- **The last value deletes the Topic.** When the values removed are every live
  value of the Topic, the commit deletes the Topic exactly as a delete does, so
  a Topic never stays live with no value.
- **Accepted input fits the marking budget.** The supplied-item limit is
  below the store's 1,000-distinct-value capacity, because marking costs one
  budgeted row (§13). When the by-bytes lookups or the liveness checks of
  their matches would pass the read bound, the commit rolls back having
  changed nothing and reports that it must stage, and core runs the
  remove staged on the owner's lease (§9, The staged remove) with identical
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
by-bytes bucket's read bound (§9, When an add is staged).

### The purge primitive

One function deletes the rows of a set of one owner's value numbers, whoever
calls it (a visible commit or a clean-up batch). It also owns the
[awaiting-purge lowering](#the-awaiting-purge-count), so every deletion path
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
behind (§19, Inline or deferred; §9), and the space of replaced vectors. It
runs in `recall serve` only, in the one
Topic worker (`internal/worker/topic_cleanup.go`) whose other job is the
expired-lease sweep. Row batches are in `internal/store/topic_purge.go`,
vector-space batches in `internal/store/topic_vecspace.go` and the
sweep in `internal/store/topic_lease.go`; each file's header states its part at
code level.

Physical deletions use the shared
[awaiting-purge lowering](#the-awaiting-purge-count); mark clearing never changes it.

### The kinds

Row discovery reports the first kind with work, in this order, so each kind
makes the next possible:

1. **Complete moves** (`complete_moves`) re-stores eligible live values at their
   reserved positions and purges final non-live rows through the shared
   `RunTopicMergeBatch`, with the clean-up transaction kind. The placement and
   mark-preservation invariant is in [§23](#one-level-deep). Moves precede purge,
   so a move normally purges its own collapsed rows.
2. **Purge** deletes the rows of values that are not live (§11): removed by a
   visible commit or a published remove stage, stored under a deleted Topic, or
   staged by an abandoned stage, or finally collapsed by a merge. The general
   merged-source branch checks the owner-scoped target before reading source
   values and excludes sources whose target is live. Their final non-live rows
   are found through the sparse mark and finished-stage branches. The shared
   purge rule rejects live merged-in rows and every row carrying an in-flight
   stage's reference or mark.
   It uses the one row-deletion function (§19, The
   purge primitive), so a purge batch deletes the value, index and vector rows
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
  the cost of a read otherwise changes: the by-bytes read bound (§9, When an
  add is staged) and the status read (§18) get cheaper as rows go.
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

`TestTopicVectorSpaceLayout_*` in `internal/store/vec_test.go` pins the
layout, point-delete and insertion roles, isolated empty-chunk deletion and
the failure caused by deleting the highest chunk. The copy pin leaves chunk
id gaps and checks real-row-id pairing, KNN results and allocation of a new
chunk after `VACUUM INTO`, the driver's backup API and in-place VACUUM.
An SQL dump and restore can renumber real blob row ids after those gaps;
the [operator backup rule](../operator/setup.md#backup-rule) preserves
the pairing. The pins run through `store.Open` on the shipped SQLite 3.47.0
WASM bundle (`internal/sqlitewasm`, including its schema-hash allocation
patch), ncruces/go-sqlite3 v0.20.0 and sqlite-vec v0.1.6. A native substitute
does not verify that runtime. Pin failures name sqlite-vec and require
reworking these primitives and backup advice before a dependency change.

### The loop

The loop and its first expired-lease sweep start only after startup's Topic model
reconciliation succeeds, or is skipped because no embedder resolved
([The current Topic model](#the-current-topic-model)).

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
clean-up for the write lock. `Runtime.StartTopicBackground` sets the hold
from the routing decision (an upgrade or a resume of one, and no other), so it
is set before the engine begins, and serve calls `ReleaseTopicUpgradeHold`
when the engine returns successfully. After an engine failure serve shuts down
and the hold stays. The hold pauses batches only; the sweep keeps running.
Topic results and usage are unaffected.

A test seam holds the batches too, named only through the setup.md seam list
([setup.md](../operator/setup.md#test-seams)): while it is unset nothing pauses.
While it is set and its file is missing, batches hold, and they run once the
file exists. The sweep ignores it.

### The expired-lease sweep

A write that finds an expired lease resolves it as described in §9,
Abandonment, but an owner that never writes again would keep a dead stage
forever. The sweep is serve's answer: it runs once at start and then every third
of the lease period, across owners (a permitted cross-owner read), and is never
held by the upgrade or the test seam.

It finds the owners whose lease the expiry rule (§9, The clock) judges expired,
in a read snapshot, and abandons each in its own spaced transaction that reads
the lease again first: a lease renewed or taken afresh since the snapshot is
left alone. The effect is the one abandonment always has: the stage recorded
abandoned, an abandoned add's created Topic recorded deleted with its key rows
deleted, the lease cleared. The stage's rows and marks stay, without effect, for
clean-up. A failure on one owner does not stop the others.

### Where it starts and stops

`serve.Runtime.StartTopicBackground(ctx, decision, log)` starts the worker. serve
calls it once, in `cmd/recall/serve.go`, after startup routing has finished its
work (a cancelled upgrade's row cleared, the normal route's orphan cleanup run)
and after the connectors start. It is never called from `OpenRuntime`: that
runs before routing, when the upgrade hold is not yet known, and it is also what
every command that opens a runtime calls, so none of them starts Topic
background writes. It runs in every serve,
with or without an embedder, because it needs only the store.

The worker is a runtime worker started with serve's run context. On shutdown serve
cancels that context, which ends an in-flight transaction (rolled back), waits
for the upgrade engine, and closes the runtime, which stops its workers
before the store closes (ingester.md, Serve posture).

The one-shot CLI runs neither the sweep nor clean-up. It completes physical
merge moves only within a merge call (§23). Other deferred work waits for a
serve, without affecting visible values or usage; its retained rows can cost
reads (§18) and affect lexical statistics (§11).

## 21. Lexical matching and scoring

Topic search finds an owner's values by words. The operation is
`internal/core/topics_search.go`, the lexical read `internal/store/topic_lexical.go`
and the cursor `topic_search` in `internal/core/cursor.go`. The caller contract
(parameters, result shape, refusal texts) is in
[topic-reads.md](../reference/topic-reads.md#recall-topic-search), with paging
in the [Shared pagination contract](../reference/pagination.md);
this section is the matching and scoring design.

### The lexical document

A value's lexical document is two rows matched and scored as one: its own row in
the owner's value index and its Topic's one row in the owner's key index, the
Topic's key document (§10). Keys live in one document per Topic, so a change to a
Topic's keys (an alias add or alias remove, §22, or a merge, §23) rewrites at most two index rows,
whatever the Topic's size; a
per-value copy of the keys would rewrite a row for every value. A Topic's keys therefore act as part of each of
its values for search, and a query naming only a key reaches the values the key
names.

### Query words

- The text is split on whitespace and each word becomes one quoted FTS5 phrase,
  quoted by the function message search uses, so no input can inject an FTS5
  operator.
- FTS5's own tokenizer decides which words are tokenless (punctuation only, an
  emoji); no Go-side character class does. The check runs the words through a
  private in-memory FTS5 table with the owner indexes' tokenizer and reads back,
  through its vocabulary table, which words produced a token. It never touches
  the database file, so the one-shot CLI's read-only open stays read-only, and
  nothing persists between calls.
- Tokenless words are dropped. A query whose words are all tokenless matches
  nothing: an empty page, not an error.

### Matching

- **All words.** A live value matches when every remaining word matches its own
  row or its Topic's key document. Different words may match different rows.
- **Any word.** The store also offers the form where one matching word is enough.
  The internal hybrid path uses it (§25).
- **A word never spans the two rows.** A word that tokenizes to several tokens is
  one phrase and matches inside a single row; its tokens are not split between
  the value and the key document. Combining words preserves each quoted phrase.
- **A key-only query matches every live value of its Topic.** Every word is in
  the key document, so each value of the Topic matches.
- **Case and accents.** Matching is case- and accent-insensitive through the
  indexes' tokenizer, as message search is, with no full case folding. Key
  resolution (§12) is different: it folds fully.

### Scoring

The score is the negated `bm25()` of the value row plus that of the key document,
each computed for all the remaining words joined by OR over its own index; a row
that matches none of them adds 0. Higher is better. When the Topic's keys hold no
query word, the score is exactly message lexical search's score for that row
under the same statistics, which is why ordering behaves as message search does.
There is no recency weighting.

### Statistics

Each owner has its own two indexes (§10), so a query's scores depend only on the
owner's own rows and one owner's data never shifts another's scores. Within an
owner, the value index also holds the rows of staged values and of values awaiting
purge until they are published or purged: they count in the statistics and never
match (§11). So scores may shift while a staged write or clean-up of that owner is
outstanding; otherwise a repeated search over unchanged data returns identical
results, order and scores. A test that compares scores waits for both first.

### Ranking and order

A result's place is its score descending, then the folded display key of its Topic
ascending (bytewise, which is code-point order), then its position ascending, a
total order. A search ranks the top `max_total` + 1 candidates (saturating) on
every page, one more than the budget so the last page can tell that results remain
beyond it, and a page takes the candidates strictly after the cursor's place.

### Scope and chains

- Scope is one Topic (`key`) or every live Topic of the owner. Search reads no
  message data and takes no lease, and it never waits for a staged write (§9).
- `found` appears only within one Topic, and `display_key` only across Topics; it
  is the Topic's display key, never an alias. A Topic that is not live reads as
  not found.
- Every page re-runs the search with the chain's frozen parameters (mode, text,
  scope, `k`, `max_total`), over one store snapshot, and resumes after the last
  result of the previous page. A within-Topic chain follows its Topic by
  owner-local number. The default budget is 100, so a default chain stops there
  and reports `more_beyond_budget`.
- The `topic_search` cursor is §17's; it holds the frozen mode and text, the
  scope, and the last result's place, with the score as the exact bits of the
  floating-point value, so the resume comparison is bit-exact.

### Modes and the refusal

There are three modes, `lexical`, `semantic` and `hybrid`; the default is
semantic. A call's effective mode is the one supplied, else the default. The
8,000-byte limit on `text` (the embedding bound) applies at tier 5 only when the
effective mode is semantic or hybrid, so an over-limit text beside `browse` reports
the mode error and an invalid mode never triggers the limit. Tier 5 checks, in
order: `text` (required, valid UTF-8, the limit), `key`, `mode`, `k`, `max_total`.

Both surfaces supply the embedding inputs for semantic and hybrid search;
§25 defines their query embedding, tier-6 availability and terminal whole-input
refusal. Lexical search consults no embedder.

### The read bound

Search is not under §14's 1,000-value-row bound. Across Topics, one combined
value MATCH joins the quoted phrases with AND for all words or OR for any word.
Topics whose key document matches query words add key-assisted candidates:
indexed Topic/source reads enumerate their stored values, including sources
awaiting physical merge completion. For all-word queries, a rowid-bounded
value MATCH checks the phrases not satisfied by the key document and exact
membership in that Topic's stored values. A key document that satisfies the
query alone adds all its stored values directly; for any-word queries, any
key match does so. Candidate IDs are deduplicated before ranking. Within one
Topic, a separate statement enumerates its stored value IDs through the Topic
index, including sources awaiting physical merge completion. Value matching
and scoring seek that set's minimum-to-maximum FTS rowid range and check exact
membership, so interleaved values outside the scope cannot become candidates.
The shared key document is checked once per query word; the remaining phrases
form one value MATCH with AND for all words or OR for any word. When the key
document satisfies the query alone, every scoped value is a candidate.

An across-Topic read first probes the owner's key index for any query phrase
in the same read snapshot as ranking. When none matches, ranking uses the
combined value FTS cursor directly, without materializing candidate IDs or
score tables. The bundled `recall_bm25` scorer shares native BM25 statistics,
cache and arithmetic while counting each phrase's occurrences directly; it
avoids constructing a merged occurrence array. Topic indexes have one column
and use default weights, so the scorer counts position-varint terminating
bytes rather than decoding offsets. Explicit weights and multi-column indexes
retain the position-list iterator and weight-addition order. Its exact score
bits are checked against native `bm25`, whose occurrence enumeration remains
independent
([SQLite bundle](../../internal/sqlitewasm/README.md#topic-bm25-scorer)).
The score retains the value-plus-zero addition for a missing key score.

When a key document matches, scoring uses one materialized `bm25()` pass per
index, never a separate FTS cursor per candidate (which would repeatedly scan
posting lists). Within one Topic the scoring cursors use the same value range
and the target's key row, retaining owner-wide BM25 statistics. Both scopes
share liveness, merge placement, score arithmetic, ranking and cursor order; scoped ranking
seeks each candidate value by primary key.

The per-bot value cap bounds live values, not physical search work (§14).
Scoped enumeration also includes staged and unpurged rows; FTS work depends
on the retained rows and rowid span, which may include other Topics.
A key match can require ranking every live value of the scoped Topic.
Only the top `max_total` + 1 are retained. The read snapshot writes nothing,
and it is not a by-bytes lookup, so it charges no read counter.

### Cost

Separate value rows and shared key documents keep key changes cheap. Scoped
reads avoid owner-wide candidate expansion, but cost still depends on the
rowid span and matching population; a single Topic holding the owner's entire
population remains a broad read. The
[test writing guide](../guides/test-writing-guide.md#topics) defines the local
timing regression protocol, workload shapes, paging depths, concurrency
evidence and headroom thresholds. Compliance with
[§26](#26-performance-targets) requires the real release gate.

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
[conditional outcome guards](#background-embedding-store-apis).

### Key changes and re-embedding

An alias add with a new key, an alias remove that removes a key, or a merge
changes the effective Topic's key version. Every live value of that Topic
(the into-Topic for a merge) is re-embedded in the background, never during the
call. Values with current-model vectors at older versions are awaiting; they
retain their previous semantic ranks until [atomic replacement](#background-embedding-store-apis),
with no searchability gap.

Successive changes before processing coalesce into one embedding per value
from the final ordered keys. If keys change while an embedding is in flight,
its stale outcome is discarded and selection takes the latest version again.
The [three conditional outcome guards](#background-embedding-store-apis) prevent
an older-keys vector landing after a newer one, and prevent a removed value or
deleted Topic from reappearing. Calls that change no key create no such work.
Upgrade suspension and the two incoming-vector cases are in
[The derived backlog](#the-derived-backlog).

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
(§9, The staged alias add).
There the named keys are classified in read snapshots of at most 1,000 folded
forms each and the largest-live-value walk is continued across snapshots (§14,
The continued walk), so every snapshot stays within the same bounds and the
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
shared staged-write flow (§9, The staged merge), with identical visible results.

Collapse and physical completion maintain the
[awaiting-purge count](#the-awaiting-purge-count) through the shared deletion primitive.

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
state is anomalously finished ([§20](#the-kinds)). Both modes preserve the
marks and embedding facts of moved values, never write a stage or lease and
never wait for a write lease. Thus moving a row changes neither a staged
write's outcome nor its marks. The single-transaction merge and the staged
merge's lease take use the normal owner-lease retry (§9).

### The merge bound

For two different existing Topics, the largest live value of either Topic,
plus the combined key size (including the separator between their key blocks),
plus the 64-byte overhead must fit B, 8,000 bytes (§22, The alias-add bound).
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

## 24. Query logging

Every operation, including any added later, routes both its open-store and
state-directory forms through `runTopicCall` in `topics_querylog.go`. The
single preamble classifies the caller once; its finalizer observes the final
outcome after Topic transactions have committed or rolled back. CLI and
serve bindings pass the resolved query-log switch, diagnostics writer and
surface. Logging is separate from the Topic transaction record and batch
spacing and never changes a result or error.

`store.InsertTopicQueryLog` inserts `query_log` and `topic_query_log` in one
transaction: either both rows commit or neither does. The companion carries
Topic facts without changing the message table's columns or message rows;
message writes have no companion and Topic writes have no `query_results`.
Each logged Topic call gets a fresh internal request ID, including each page of a
cursor chain. There is no cumulative update of a preceding page's row.

The captured record accepts only submitted keys and aliases, optional
intent, fresh search text, mode and paging facts. The store logging boundary
must never receive values, owner text, cursor text or the declaration. Diagnostics must also
exclude keys, aliases and query text. Failures are swallowed with at most
one privacy-safe diagnostic. The exact caller contract and no-row cases
are in [Topic query logging](../reference/topic-overview.md#topic-query-logging);
[setup §8](../operator/setup.md#8-query-log-recall_query_log) owns column,
encoding and inspection details.

No row is attempted with capture off, before successful classification
(tiers 1–3), on a database failure, or for admin under a deployment config
error. Invalid CLI configuration also stops before logging. A CLI call
records original database existence before classification or an operation
can open a writer. Its own read work stays read-only. For logging it reuses
an operation's writer, or opens a writer only for a database that existed
at entry. Successful work that created a database may log there, but a
refusal may not. This prevents logging from creating a database solely to
record a read or refusal, including a refused write that created an empty
database for its checks.

The approved deviation from retaining submitted aliases is deliberately
bounded: any otherwise-loggable refusal with alias input over either the
raw-byte or supplied-item bound records `{}` for parameters, even if a tier-4
or tier-5 error precedes the per-call-limit check. Counting and validation continue while excess
input is discarded. Bounded memory takes precedence over logging
pathological input; retaining discarded bytes would violate that bound.
The actual error text and tier, every limit, within-bound alias logging and
all no-row gates are preserved. Per-call-limit refusals also record `{}`;
embedding-bound refusals otherwise keep submitted parameters. The terminal
tier-less whole-query refusal (§25) is explicitly eligible for this same
finalizer and its privacy gates, despite having no numeric tier.

Verification spans `internal/store/topic_querylog_test.go` (atomic row pairs
and NULLs), `internal/core/topics_querylog_test.go` (all operations and both
forms, no-row gates, staged outcomes and failure isolation),
`cmd/recall/topic_querylog_test.go` (switch and database-existence rules) and
`test/acceptance/topics_logging_test.go` (shared surface row-content and
parity table). Every new operation or search mode extends that table. The
never-exposed sweep reads companion columns too; testkit helpers and their
usage are in the [test writing guide](../guides/test-writing-guide.md#topics).

## 25. Internal semantic and hybrid search

CLI and MCP execute the same core paths in `topics_semantic.go` and the store
KNN read. Serve's search closure passes `WithTopicSearchEmbedder` with
`rt.Embedder` and `rt.TopicEmbedderProbe`. The CLI passes
`WithTopicSearchEmbedderResolver` around the existing `resolveEmbedder`, called
lazily once after all tier-5 checks. Core alone makes the mode decision;
lexical search and other Topic operations never consult these inputs. The
shared description in `topics_describe.go` is both CLI long help and the MCP
tool description; no tool schema or registration differs by mode.

Adds create no vectors inline. The [Topic embed worker](#the-topic-embed-worker)
embeds eligible values in the background; until a current-model vector is
recorded, semantic pages omit the value and count it as not yet searchable,
while hybrid can return its lexical match.

### Query embedding and refusals

The shared runtime availability resolver uses `tei.Client.Health`: a
`GET /info` with valid JSON and a nonempty `model_id`, with no inference
request. Serve and one-shot status, message queries and semantic/hybrid Topic
search use this metadata check under the availability probe deadline (500 ms
by default). It establishes HTTP and model-metadata availability, not inference
correctness, so queued embeddings do not consume the health budget. Actual
embedding calls still detect inference failures. Startup validation uses
`tei.Client.Probe`, which also embeds a probe input to measure the served
dimension for the model-config gate; the runtime health check does not replace
that validation.

After all tier-5 checks, absent inputs, failed resolution, a down probe or no
recorded current Topic model give `embedding backend unavailable` without an
embed call. Backend details never reach the caller. An available query is
embedded once per page as one input with `WithNoTruncation`, bypassing recall's
background embedder gate. The query can still queue behind background inference
inside TEI; metadata health requests avoid that inference queue. Embedding
precedes the page's read snapshot to avoid holding that snapshot during a slow
backend call; the snapshot re-reads the current Topic model and refuses if none
is recorded.

Only a single-input rejection with status 400, 413 or 422 gives
`text: too long for the embedding backend; shorten the query`. This terminal,
tier-less refusal follows every other check, and returns no answer or truncated
text. Every other failure means `embedding backend unavailable`: status 0
(an undecodable rejection), other 4xx statuses, 5xx statuses, transport errors,
timeouts, a wrong vector count or dimension, and non-finite vectors. Status 0
cannot establish that the backend refused the input whole; query classification
therefore has its own rule rather than the worker retry classifier.

### Legs, ordering and chains

Semantic search ranks the live in-scope candidates described in
[Vector partitions and KNN forms](#vector-partitions-and-knn-forms) by negated
vector distance, with no cutoff or recency weighting. Values awaiting
re-embedding after a key change, or failed values with a recorded current-model
vector, rank on that existing vector.

Hybrid reads the [any-word lexical leg](#matching) and the semantic leg in the
same snapshot. Each leg ranks the top `max_total` + 1 candidates, saturating,
on every page. Core fuses their ranks with the message constant `rrfK` = 60;
a value in both legs adds both reciprocal-rank contributions. Values without
a recorded current-model vector participate only through lexical matching.
Hybrid never falls back to lexical when embedding fails.

Both modes use §21's total order, frozen chain parameters, exact score-bit
cursor encoding and strict resume after the previous result. Page size, the
remaining delivery budget, `has_more` and `more_beyond_budget` use the same
rules as lexical search. Admin with a target reads that owner's scope exactly
as the owner would.

### Not-yet-searchable count

Every semantic and hybrid page includes `not_yet_searchable`, including 0;
lexical pages omit it. It counts live in-scope value rows without a recorded
current-model vector in the page's snapshot, using the same
`topicNoCurrentVectorSQL` predicate as status (§18). Values awaiting purge never
count. Values awaiting re-embedding, and failed values that still have a
current-model vector, do not count. A physically present vector not recorded
on its value row does not make it searchable or change its derived state
(§18). With no recorded model the store
counts every live in-scope value, while core refuses the search. An unknown
owner or Topic gives no hits and a zero count; a within-Topic chain whose Topic
disappears returns the not-found page with count 0.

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
calls contribute no Topic transaction holds. The absolute transaction ceiling
in [§13](#13-the-row-budget) is logged separately, with deterministic budgets
and [spacing](#15-batch-spacing) checked over complete records after shutdown.

Semantic and hybrid searches run within and across Topics in three conditions:
no cleanup outstanding exercises the across-Topic partition-only form; held
cleanup with obsolete vectors exercises the IN-set form; full-vector churn
followed by cleanup and compaction exercises reclaimed vector space.
Within-Topic searches use the IN-set form throughout. See
[KNN forms](#vector-partitions-and-knn-forms),
[cleanup](#20-clean-up-and-the-expired-lease-sweep) and
[vector space](#vector-space). Every condition retains the full live workload;
held cleanup restores deleted live Topics before timing while obsolete rows
remain. Every mutation sample verifies independent exact before/after state
outside the timed RPC, so a successful state-only result cannot admit a no-op. Timed merges
join disjoint 250-value Topics, so duplicate collapse
does not add physical deletion work; the [merge rules](#23-merge-placement) and
[inline vector limit](#19-remove-delete-and-deferred-physical-work) still
govern physical work rather than a blanket assumption about non-delete writes.

`testkit/topic_perf_dataset.go` owns the workload, sample minima and
`TopicPerfOperationP95`, `TopicPerfMergeP95`, `TopicPerfSearchP95` and
`TopicPerfHoldP95` constants. The release-tagged `TestTopicsPerf_FullWorkload` in
`test/acceptance/topics_perf_test.go` asserts these targets through reused MCP
owner sessions. It runs only through the `Makefile` release gate after
pre-flight, serially with all other timing work on the shared embedder.
The [test conventions](../guides/test-writing-guide.md#topics) and testkit
package comment describe setup and ownership. Measured results belong only
in the external run record; these design targets remain unproven until an
authorized real release run records them.

The release-tagged `TestTopicsWriteLock_HoldSpacingAndAvailability` in
`test/acceptance/topics_writelock_test.go` checks the absolute 250 ms
`TopicHoldLimit` and minimum 150 ms `TopicBatchSpacing` under the full
25,000-value worst cases against running serve with the real backend.
Seeding/restoration are stopped setup: their deterministic records remain
checked, while hold and cross-process recorded-end spacing assertions cover
the measured non-seed windows. Untagged tests record holds, with the narrow
250 ms assertion for served pass restart `worker_write` records defined in the
[Topics test conventions](../guides/test-writing-guide.md#topics). This
fake-model assertion does not establish compliance under the full real-model
release workload. Successful validation of the current implementation
under the complete real-model release workload remains pending; measurements
and run history belong only in the external run records.

The foreground classes cover full-Topic delete and asymmetric merges in both
directions, small alias writes on a full Topic, the maximum-key Topic, bulk
aliases, the maximum-byte 256 × 4,096-byte add, and the full 25,000-value
add/remove population through bounded calls. Maximum-key setup/removal uses
bounded calls preserving all 2,667 aliases. The unsplit 2,667/314,432-alias
and 25,000-value calls are atomic count-limit refusal cases, with no lease or
mutation. Separate permitted read-bound add/remove and alias-add checks
retain actual staged work; a read-bound CLI add is killed after renewal and
reclaimed by the resident expired-lease sweep, preserving the pre-existing
Topic. Staged alias add takes a lease and performs checks without staging
rows. The full workloads and fixture interfaces are in the
[test writing guide](../guides/test-writing-guide.md#topics). The 64-value, 1 KiB inline delete runs first and
proves its vectors occupy a chunk's final slots through the numeric read-only
slot reader before deleting exactly the inline limit. Ordinary one-alias
writes and the reverse one-value merge remain single-transaction. A
held-cleanup follow-up merge of one duplicate forces outstanding foreground
move completion without reducing the 25,000 live values. See
[staged writes and lease](#9-staged-writes-and-the-owner-lease),
[inline limits and deferred work](#19-remove-delete-and-deferred-physical-work),
[aliases](#22-keys-aliases-and-key-versions) and
[merge placement](#23-merge-placement).

Background classes cover four complete key-change rounds across an owner's
100 Topics of 250 values, global three-in-four removal across another owner's
25,000 values, compaction and chunk deletion, independent phase-end and
steady-start replaced-model deletion passes, and a non-live stale-current
vector pass. Stable current-key anchors prevent empty-chunk deletion from
bypassing compaction while retaining all four 25,000-vector replacement
rounds. Extras/anchors are removed and the full seven-owner base restored
before each pass premise. Both deletion passes begin with 175,000 recorded
current vectors beside 175,000 unrecorded replaced-model vectors; phase-end
starts already re-embedded. The stale pass retains those current live vectors,
covers every stored row and deletes the 175,000 unrecorded stale vectors under
core-deleted non-live rows before cleanup is released. Joined per-serve gate
logs, including straddling batches, prove zero actual Topic embedding inputs
in no-worker pass windows as well as zero worker writes. See
[embedding and passes](#the-topic-embed-worker),
[cleanup](#20-clean-up-and-the-expired-lease-sweep) and
[vector space](#vector-space).

Each measured window includes an independent store handle writing message
query-log rows every 20 ms, alongside successful logged MCP message queries
on a separate session while serve is up. The probe reports whole-write-call
duration, an upper bound on lock wait with no wait ceiling; every write or
message-query failure fails the test. Joined final checks retain all required
changed transaction kinds, exact work/query-log counts, deterministic record
limits and every partition's chunk bound, including one chunk for empty
partitions. The fixture's independent safety deadline is derived from the
full deletion and retained-live scan batch counts, batch spacing and permitted
hold, plus churn, merge and other-work allowances with a 1.5x margin. It does
not relax any workload, hold, spacing or per-operation requirement. Concurrent
message queries have their own per-call deadlines, independent of fixture
cancellation. Stopping their loop prevents another call and joins the current
one before closing the session; genuine query, timeout and close errors
remain failures. The shared dataset/probe APIs, budget calculation, full
workload premises and exact directory cleanup ownership are described once in the
[test conventions](../guides/test-writing-guide.md#topics) and testkit package
comment. This timing test runs serially through the same authorized release
gate and pre-flight; measured waits, holds, gaps and verdicts belong only in
test logs and the external run record.

## The embedder gate

### One gate per serve

recall serve has exactly one gate. serve.OpenRuntime creates it, with
its log sink, before any worker starts, whether or not an embedder
resolved, and Runtime.EmbedGate returns it. Every producer of the
process shares that one gate.

### Who passes the gate

Message batches (SideMessage, KindMessage) come from three producers:

  - the item embed worker (ProducerItemEmbed);
  - the chunk worker (ProducerChunk), for its chunk-text embeds and
    for its embed-health re-send, the re-send of the latest answered
    chunk text that the embedder's health breaker uses as its probe;
  - the upgrade engine (ProducerUpgradeReembed), for its re-embed loop
    and its coverage check, which receive the gate through
    upgrade.EngineDeps.EmbedGate (the check through
    upgrade.CoverageConfig.EmbedGate, which Run fills from it).

Topic-side batches (SideTopic) are Topic work batches (KindTopicWork)
and backlog batches (KindBacklog), admitted with AdmitTopicWork and
AdmitBacklog. The Topic embed worker produces both kinds, keeping failed-value
retries and split calls at their selected rank. Its
[backlog withdrawal](#the-topic-re-embed-phase) preserves Topic work priority
while a backlog batch waits.

Query embeds (message and Topic searches, in serve and on the CLI)
and availability probes never pass the gate and are never counted as
batches. Query embeds use Runtime.Embedder; TEI availability checks use
[metadata without inference](#query-embedding-and-refusals).
The tier-2 Resolver and the summary worker do not pass it either.

The gate is optional on every producer: a producer built without one
(a nil *Gate) is ungated and behaves exactly as with no gate at all.
Every nil-receiver method is a no-op, admission returns at once, and
nothing is recorded or logged. Serve always supplies its gate.

### Stretches

A message producer reports each of its embedding stretches with
StartStretch and Stretch.End. A stretch runs from the moment the
producer holds work it will embed next until that work's embed call
has returned and its result has been written or abandoned, whatever
the outcome. The producers open one:

  - the item embed worker, once actual nonempty item text is resolved,
    immediately before admission, until the row's queue outcome is recorded;
    deleted items, empty text and malformed payloads open no stretch;
  - the chunk worker, once a chunk span's text is built, until the
    chunk write commits, is refused or the span is abandoned; the
    embed-health re-send runs in a stretch of its own;
  - the upgrade re-embed loop, once a non-empty batch is enumerated,
    until the batch's write and progress publish, or its halt, error
    or cancellation;
  - the upgrade coverage check, once a batch of entries with no vector
    under the new model is full (or the walk ends with a partial one),
    until the batch's write, or its halt, error or cancellation.

A claimed row alone is not work to embed. Overlapping no-op attempts must
not keep stretches open: they would hold Topic work without a message batch
advancing the turn. Producers close stretches with a deferred End, which is idempotent,
so a stretch ends on every path. No stretch spans a retry backoff, an
idle poll or an upgrade hold: between its stretches a producer's
message work is not waiting, even when its queue is not empty.
Several stretches may be open at once. Inside a stretch, each embed
call is admitted as one batch immediately before the call and
completed with Batch.Done as soon as the call returns.

### Waiting, in flight and the message turn

All four are evaluated under the gate's own mutex:

  - message work is waiting while any stretch is open or a message
    batch waits at the gate;
  - Topic work is waiting while a Topic work batch waits at the gate;
    a backlog batch is considered only while no Topic work waits;
  - a batch is in flight from its admission until Batch.Done;
  - the message turn is the set of message batches admitted since the
    last Topic-side batch completed; the first turn starts at New.

A batch waits at the gate from its admit call until it is admitted or
its context ends. Waiting reports the count per kind, so tests poll
for "held at the gate" instead of sleeping.

### Admission rules

The gate re-evaluates the rules on every stretch start and end, every
arrival, every completion and every waiter leaving:

 1. At most one Topic-side batch is in flight, and only while no
    message batch is.
 2. When a Topic-side batch completes, a new message turn starts and
    every message batch then waiting is admitted at once.
 3. Any other message batch is admitted at once, unless a Topic-side
    batch is in flight, or a Topic work batch is waiting and the
    current turn already holds a batch.
 4. A Topic work batch is admitted when nothing is in flight and
    either no message work is waiting or the current turn holds a
    batch.
 5. A backlog batch is admitted only when nothing is in flight, no
    message work is waiting and no Topic work is waiting. The Topic embed
    worker withdraws its waiting backlog when ordinary Topic work appears.

Waiting batches of one kind are admitted in arrival order. The rules
guarantee:

  - while message work is waiting, the admitted sequence never has
    two Topic-side batches in a row: after a Topic-side batch
    completes, the next admission is a message batch (rules 2, 4
    and 5);
  - a message batch waits behind at most one Topic-side batch: the
    one in flight when it reaches the gate, or the one Topic work
    batch admitted once its turn's in-flight batches drain; it is
    admitted when that batch completes (rule 2);
  - while message work is waiting it gets at least every other batch,
    and a turn may hold several message batches, so concurrent
    message producers keep their concurrency;
  - a backlog batch starts only when no message work and no Topic
    work is waiting; while it runs it is the one Topic-side batch a
    message batch reaching the gate waits behind, and when it
    completes the next batch is a message batch whenever message work
    is then waiting;
  - when only one side has work, its batches run back to back.

### The two kinds of wait

A message batch's wait behind Topic work is the time it waits at the
gate while a Topic-side batch is in flight. It is the wait the gate
bounds: rule 2 ends it when that one Topic-side batch completes. The
record and the log carry the times it is computed from, and testkit's
gate checks compute it per message batch.

The rest of a message batch's gate wait, while in-flight message
batches drain before a waiting Topic work batch, is message-on-message
wait and is not counted (Resolution 20). TEI serves concurrent
requests from one first-in, first-out queue, so a message batch sent
beside in-flight message batches waits behind them inside the
embedder anyway, exactly as it does with no gate.

### Transparency with no Topic-side work

With no Topic-side batch waiting or in flight, rule 3 admits every
message batch at its arrival, with no limit on concurrent message
batches, and stretches change nothing for message admission: they
only hold back Topic-side batches. Message embedding then runs with
no added wait and with its producers' concurrency unchanged.

### No database lock

The gate sees input counts only, never embed input text. It imports
no store, worker, upgrade or serve package and holds no database lock
or transaction; its only lock is its own mutex, never held across an
embed call or a wait.

### Cancellation

Each admit call takes a context. When the context ends while the
batch waits, the batch leaves the gate without being admitted or
recorded, the rules are re-evaluated so it holds up neither side, and
the call returns an error wrapping the context's (errors.Is works).
A batch admitted before the cancellation is seen is returned as
admitted, and its caller completes it as usual. A batch admissible
at its arrival is admitted even if its context has already ended.
Every admitted batch must be completed with Batch.Done, idempotent,
immediately when its embed call ends and before any probe or store write,
including on cancellation and panic: a batch never completed stays in
flight and holds every Topic-side batch.

### The record

The gate keeps a bounded in-memory record for in-process tests: the
admitted batches (BatchRecord: sequence number, side, kind, input
count, and the times the batch reached the gate, was admitted and
completed) and the stretch starts and ends (StretchEvent: producer,
stretch identity, edge and time). Each list holds at most
Options.RecordLimit entries, DefaultRecordLimit when it is not
positive, and drops its oldest entries first. Snapshot returns a copy.
Times are wall-clock UTC with no monotonic reading. The wait behind
Topic work is not stored; it is computed from these times.

The opt-in `RECALL_EMBED_GATE_LOG` test seam records these same events without
input text. It is off when unset; the strict JSON line format, append behavior
and failure contract remain in the [`internal/embedgate` package comment](../../internal/embedgate/doc.go).
