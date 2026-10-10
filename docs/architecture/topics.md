# Topics

A Topic is a named list of text values that one bot keeps in recall.
Topics are a store separate from messages: they live in their own
tables in `recall.db` (migration
[`015_topics.sql`](../../internal/store/migrations/015_topics.sql),
whose header documents the schema), never in the message tables, and
no message read, message write or message worker touches them. Every
Topic belongs to exactly one owner, the accepted caller identity that
keeps it, and admin owns none. Topics are unrelated to the
`topic_summary` field of message search results, which is a chunk's
summary ([ingester.md](ingester.md)).

This document covers the Topic design shared by every Topic operation:
how a call's caller becomes an owner (§1), how admin names the owner it
acts on (§2), the error tiers and catalogue (§3), what a Topic call
never consults (§4), the usage read (§5) and the shared descriptions
(§6). Each section covers one concern; sections for the surfaces'
bindings and for Topic storage, writes, search and embedding join it
as they are built. The embedder gate is documented in the
[`internal/embedgate`](../../internal/embedgate/doc.go) package
comment.

The code is in `internal/core` (`topics_caller.go`, `topics_errors.go`,
`topics_describe.go`, `topics_usage.go`) and `internal/store`
(`topic_read.go`). Each file's header comment states its part of this
design at code level.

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
   check follows it (SR-9.4). An admin-issued cursor carries its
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
   cursor exclusivity when the operation takes a cursor (SR-9.4).
6. **Embedder.** Embedding backend unavailable (semantic and hybrid
   search only).
7. **Limits.** The per-call limit, then the key and value (or alias)
   size caps by position, then the embedding bound (SR-4.5's order).
8. **Conflict.** The key conflict and the last-key refusal.
9. **Caps.** Topic, then value, then storage.

The catalogue holds the texts of tiers 2 to 5 that usage needs; each
operation adds its own texts, in tier order, as it is built.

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
identical on both surfaces. A refusal is a `core.TopicError`: a tier
and a catalogue text. Its `Error()` is exactly the text, with no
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
`AnnotateOption`s) can be given to one. The database probe is the only
availability signal a Topic call consults. A model upgrade, an
upgrade-in-progress status, a down chunker, a missing ingest source
and connector health never refuse a Topic call.

The classification and the usage read read poster records and Topic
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
extend. `intent` is accepted and has no effect on the result.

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

`TopicUsageStateDir` never opens the database for writing, creates it
or migrates it: classification reads through the read-only records
view and usage through `store.ReadTopicUsage`, which opens the existing
database read-only. A missing database, or one whose `user_version` is
below 15 (before migration 015 created the owner table), reads as all
zero with no error, and its bytes and `user_version` stay as they were.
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

## 7. How it is verified

- **`internal/core/topics_identity_test.go`**: every SR-1.1 deployment
  state against the whole caller roster (`testkit.CallerRosterEntry`'s
  Topic expectation), on both core forms; that message-visibility
  settings change no outcome; that admin needs a present secret; no
  caching and a retired owner; the targeting table; and the one refusal
  text for every cause.
- **`internal/core/topics_errors_test.go`**: the catalogue, the tier
  rows, that a pair of errors reports the earlier tier, and that no
  error text holds submitted text.
- **`internal/core/topics_ops_test.go`**: the usage result's shape and
  limits, an owner reading only its own figures, an unknown owner
  reading as zeros, `intent` having no effect, message availability
  never refusing usage, and the state-directory form reading only.
- **`internal/core/topics_describe_test.go`**: the descriptions and
  group help.
- **`internal/store/topic_read_test.go`**: owner scoping, the usage
  statement's plan, the one snapshot, the read-only form against an
  absent, pre-015 and unreadable database, and that errors never hold
  the owner.

Usage figures are set in tests by `testkit`'s usage-only owner seed
(`testkit/topic_usage_seed.go`), which writes an owner record's
counters directly.
