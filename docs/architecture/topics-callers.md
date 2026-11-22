# Topics: callers and errors

Part of the [Topics design](topics.md), which indexes every section. How a Topic call's caller becomes an owner, how admin names its target, the error tiers and catalogue, and what a Topic call never consults.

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
  ([read-path-visibility-modes.md, The refusal order](read-path-visibility-modes.md#the-refusal-order),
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
admin access ([read-path-visibility-modes.md, The admin check](read-path-visibility-modes.md#the-admin-check));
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
  enforcement latch ([read-path-visibility-modes.md, The latch](read-path-visibility-modes.md#the-latch)),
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
  ([engineering-best-practices.md, Secrets](engineering-best-practices.md#secrets)), so a target equal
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
6. **Embedder.** Semantic search off, otherwise embedding backend unavailable
   (semantic and hybrid search only, including default mode and continuations).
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
the semantic and hybrid path checks the [semantic-search switch](semantic-search.md#semantic-search-switch)
at tier 6, after caller, targeting and validation checks. If on, it also consults
its supplied embedder probe (§25). A model upgrade, an
upgrade-in-progress status, a down chunker, a missing ingest source
and connector health never refuse a Topic call.

The classification, the usage read and the add read poster records and Topic
tables, never messages, so they take no message read decision
([read-path-visibility.md §12](read-path-visibility.md#paths-that-deliberately-take-no-decision)).
