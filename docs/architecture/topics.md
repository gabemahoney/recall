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
never consults (§4), the usage read (§5), the shared descriptions
(§6), the CLI binding (§7), the MCP binding (§8) and staged writes and
the owner lease (§9). Each section covers one concern; sections for Topic storage, writes, search and
embedding join it as they are built. The embedder gate is documented in
the [`internal/embedgate`](../../internal/embedgate/doc.go) package
comment.

The code is in `internal/core` (`topics_caller.go`, `topics_errors.go`,
`topics_describe.go`, `topics_usage.go`, `topics_add.go`,
`topics_add_input.go`, `topics_staged.go`), `internal/store` (`topic_read.go`,
`topic_add.go`, `topic_lease.go`, `topic_live.go`), `internal/config` (`topicsconfig.go`), the CLI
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

## 7. The CLI binding

`recall topic` is a command group with the subcommands `add` and `usage`,
and each later operation joins at its place in the unknown-subcommand
text's order. The binding (`cmd/recall/topic.go`)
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

`recall topic add` reads its `--values-file` between steps 3 and 4 (below).
So with several faults at once the caller sees the earliest: a parse
error, then an invalid `topics.yaml`, then an invalid `RECALL_QUERY_LOG`,
then an unreadable `--values-file`, then a database that cannot be read,
then the caller-identity and targeting refusals. A refusal at any step leaves the state directory
unchanged: the enforcement latch stays unset and no database is created
(opening an existing one read-only may leave empty `-shm`/`-wal` files).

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

### Add's value input

`recall topic add <key> [<value>...]` feeds core's one value accumulator
(`core.TopicValueInput`) with the positionals after the key, then the
content of `--values-file <path>` (`-` is standard input). Positions are
0-based over that combined list. Core's accumulator, not the binding,
computes every value fact, so the CLI and MCP agree on the same bytes.

- **Streaming.** The file is read in fixed-size chunks and handed to the
  accumulator as it goes; the binding never holds the whole input, and the
  accumulator retains nothing past the per-call limit, so memory does not
  grow with the input. The total is still counted to the true size, so a
  refusal past the limit names the real total.
- **NUL splitting.** Items are separated by U+0000. One trailing U+0000 is
  dropped, so empty content adds nothing, content with no U+0000 is one
  item, and a lone U+0000 is one empty item (core refuses it by position).
  A multi-byte rune cut by a chunk end is judged whole.
- **The unreadable-file order.** A file that cannot be opened or read is
  one fixed text, `topic add: --values-file: cannot read the input`: it
  names the flag, never the path, whether the input was `-`, or any
  content. It is reported after an invalid `topics.yaml` and an invalid
  `RECALL_QUERY_LOG` and before tier 2, so a run with no readable input never
  reaches the database. It carries no rejection class and writes no
  invocation-log row, like every error from step 1 on.
- **No signal handling.** The command installs no handler: an add killed
  mid-way leaves its lease to expire (§9).

### Parse texts and rendering

No Topic parse text holds an argv token. The group replaces pflag's prose
with fixed texts that name the command, the defined flag where one is
involved, and the problem class: an unknown flag (with the hint that a
value beginning with `-` goes after `--`), a flag that needs a value, an
invalid flag value, and unparsable flags. A command's positional maximum
(zero for `usage`; `add` takes any number) gives `<command>: too many arguments`. A stray name
under the group gives `topic: unknown subcommand (want one of: <names>)`,
which lists the subcommands the group has, in the documented operation
order, and never the name given, whether the parse otherwise succeeded or
met a flag error after the name. All of these are `cli_parse` rejections.

Errors print as `recall: <text>` on stderr and exit 1, with nothing on
stdout. Success prints the usage table (columns `USAGE`, `USED`, `LIMIT`;
rows `topics`, `values`, `bytes`), or for add a `created: yes|no` line and a
table (columns `POSITION`, `OUTCOME`, one row per call position), or with
`--json` `core.EncodeTopicResult`'s bytes plus one newline, the text the
matching MCP tool returns.

### Rejection records

A tier-1 Topic rejection is recorded under its own keep-rule, which keeps
only recall's own names and never a token the caller typed. The rule, the
unknown-subcommand row and the tiers that write no row are in
[Recorded deviation: caller declaration](engineering-best-practices.md#recorded-deviation-caller-declaration),
beside the unknown-name rule it runs ahead of.

## 8. The MCP binding

`recall_topic_usage` is the MCP tool for the usage read, and
`recall_topic_add` the one for an add. The binding
(`internal/mcp/topics.go`) decodes arguments, checks their shape, takes
the caller from the request header, calls the closure and renders. Like
the CLI binding it checks no identity, emptiness or well-formedness:
every rule from tier 2 down is core's.

### Registration

The tool is registered through the canonical tool list (`toolNames`), the
one source of `tools/list` for serve and the `recall mcp-stdio` bridge, and
is appended after the message and poster tools, in operation order (usage,
then add). Its description is
core's usage description (§6), byte for byte, and its input schema is
hand-written: an object with `additionalProperties: false` and the string
properties `owner` and `intent`, types only (no required, enum, length or
format), in documented order. `recall_topic_add`'s description is core's add description, and its schema
has `key` (string), `values` (array of strings), `owner` and `intent`
(strings), in documented order and types only. The closures
(`Deps.TopicUsage`, `Deps.TopicAdd`) are required like every other closure,
so an assembler that omits one fails at construction. The handler runs behind the same panic guard as every tool.

A call runs in this order: the schema check, the raw decode, the caller
from the request header (never an argument, as for every tool), the
closure, the render.

### Raw decoding

Every string argument is decoded from the raw argument bytes by a scanner
in `topics.go`, without repair: invalid UTF-8 inside a string reaches core
as received, an unpaired surrogate escape becomes its three generalized
UTF-8 bytes, a valid surrogate pair and every other escape decode as
usual, and U+FFFD is never introduced. An array of strings, `values`, is decoded the
same way, element by element, in order: each element is exact bytes, and an
element that is not a string is the wrong type, so no element is dropped or
coerced. The elements feed the same accumulator the CLI feeds, so positions,
the per-call limit and every value rule are core's. A property is supplied whenever it
is present, the empty string included; absent, empty or `null` arguments
are the empty object.

The reason is parity. Core rejects the same bytes with the same tier-5
error at the same position whichever surface carried them, and the CLI
receives bytes unrepaired. `encoding/json` replaces both kinds of bad
input with U+FFFD, which would let a malformed value through as a
different, valid one on MCP only.

### Schema errors

The schema check is the existing validator in a Topic mode: it decides
each violation from the structure of the argument object, never from the
schema library's prose, which can quote values. It reports one violation,
in this choice order: documented properties in documented order for a
wrong type, then unknown properties in object order. The texts are fixed
and name a property and a violation class, never a value:

- `recall_topic_usage: invalid arguments: <property>: wrong type (want string)`
  (for an array property, `want array of string`)
- `recall_topic_usage: invalid arguments: "<property>": unknown property`
  (the name quoted, as it is a caller's spelling)
- `recall_topic_usage: invalid arguments: arguments must be a JSON object`

These are tier 1: they belong to the binding, not the catalogue, and no
closure runs on one. They are `mcp_schema` rejections; the row keeps the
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
result as structured content.

### The request-end tie

go-sdk runs a tool call on a context detached from the HTTP request, so a
dropped POST would not cancel it, and serve has no event store to resume a
result written to a request that has ended. For the Topic write tools
(`topicWriteToolNames` in `internal/mcp/requestend.go`, today
`recall_topic_add`) serve therefore ties the call's context to the POST's
own: the moment the request ends before the result is written, the call is
cancelled and a staged add abandons its stage and releases its lease (§9).
The mechanism has two halves. `trackRequestEnd` wraps serve's HTTP handler:
it first deletes any `X-Recall-Request-End` header the client sent, then for
a POST sets it to a fresh random token and records the request context under
it until the handler returns. `cancelOnRequestEnd` wraps the Topic write
handlers, reads the token from the request's header map and ties the call
context to the recorded one. A client header can neither trigger nor suppress
the tie. Every other tool, `recall_topic_usage` included, is untouched, and a
call that arrives with no token (an in-memory transport) is not tied.

The `recall mcp-stdio` bridge cancels its forwarded call when its client
closes stdin, and a killed bridge drops its HTTP connection, which this tie
notices. The bridge never retries a Topic write (`mcp.IsTopicWriteTool`) after
serve dies mid-call: the earlier attempt may or may not have taken effect, so
its caller gets the bridge's unavailable tool error. Reads keep the one retry.

### Classification and the snapshot

Serve classifies MCP callers against the deployment and admin secret it
resolved and loaded at start, and reads the `topics.yaml` snapshot it
took at start, so an edit to `connectors.yaml`, `visibility.yaml`, the
secrets file or `topics.yaml` reaches Topic calls at the next start. A
one-shot CLI call resolves the deployment and loads the secret and
`topics.yaml` on every call (§1, §7). Both give the same outcome for the
same state; the difference is when a change is seen.

### Availability

Serve builds each Topic closure (`buildTopicUsageClosure` and
`buildTopicAddClosure`, beside the query closure) with the store, the start-time deployment, the Topics snapshot
and the database probe, and nothing else. It never attaches the message
availability gate, the ingest gate or the embedder gate (§4). With the
database probe down every Topic call gets exactly `database unavailable`;
no other probe is consulted. Topic data is in the same database but no
message-side condition bears on it: a model upgrade in progress, a down
chunker or a missing ingest source says nothing about whether a bot's
Topics can be read, and refusing on one would take away a read that is
safe. The probe is the one signal that the read cannot be answered.

## 9. Staged writes and the owner lease

A write too big for one transaction is staged. Staging keeps every
transaction inside the row budget and the write-lock hold, and keeps a
large write invisible until it is whole. The code is
[`internal/core/topics_staged.go`](../../internal/core/topics_staged.go) (the
flow and the renewal routine),
[`internal/store/topic_add.go`](../../internal/store/topic_add.go) (the steps)
and [`internal/store/topic_lease.go`](../../internal/store/topic_lease.go)
(the lease); their comments hold the code-level facts, and this section holds
the design. Add is the only staged operation so far.

### The four steps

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

An add runs staged when it carries more than 500 distinct values, or when its
single-transaction attempt rolls back because its by-bytes reads would pass the
read bound (`store.ErrTopicMustStage`). Tier 5 and the per-call limit have
passed before the choice. The caller cannot tell which side fell where:
results, outcomes, positions and errors, and their order, are identical.
The 500-value threshold is the row budget (1,000) over the two rows a value
costs.

A known limit: one value's hash bucket is read whole under the 1,000-entry read
bound, and the by-bytes lookup reads every row stored under the Topic with that
hash, live or not. A bucket passes the bound by deliberate 64-bit hash
collisions, or by more than 1,000 not-yet-cleaned rows of the same bytes left by
abandoned stages. That add fails with `database unavailable`. Supporting it
would mean reading the bucket in pages across snapshots under the lease.

### The owner lease

The owner record holds at most one lease holder, its stage and the expiry of
the holder's claim. Leases are per owner: every statement applies one owner's
internal number, and none reads another owner's lease, so other owners never
wait.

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
  and neither does any other owner's write. The wait follows the store's clock
  and sleep, so an in-process test drives it with a fake clock.
- **Abandonment.** A write that finds an expired lease abandons it in its own
  transaction and proceeds: it records the stage abandoned, deletes a created
  staged Topic's key rows (so its key is free) and records that Topic deleted,
  and clears the lease. The stage's value rows stay, without effect: they are
  never live and never counted. No write depends on a sweep to find an expired lease; a serve-side
  sweep of expired leases is not part of this design yet.
- **Release.** A refusal, a failure, or a caller that goes away abandons the
  stage the same way and releases the lease at once, on a short context
  detached from the call's own. "The caller goes away" is the call's context
  being cancelled: an MCP call cancelled, a session closed, serve shutting
  down, or the call's HTTP request ending before its result is written (§8,
  The request-end tie). A killed one-shot CLI process is not seen; its lease
  expires instead.
- **Crash.** A crash before the publish leaves nothing visible, and the lease
  holds the owner's writes until it expires, about 30 seconds after the last
  renewal; then the owner's next write abandons it. A crash after the publish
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
`RECALL_TOPIC_PAUSE_BEFORE_PUBLISH` names a file; a staged add that has staged
everything holds before its publish, renewing its lease, until the file exists,
its call ends or the lease is lost, so a test can observe a written, unpublished
stage. Both are read where the add runs and are documented for operators in
[setup.md](../operator/setup.md#test-seams).

## 10. How it is verified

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
- **`internal/core/topics_input_test.go`**, **`topics_input_internal_test.go`**:
  the value accumulator, which both surfaces feed: chunk splits and whole
  items give the same facts, positions and the per-call limit counted to the
  true total, and nothing retained past the limit.
- **`internal/core/topics_staging_test.go`**: the staged add in core: the
  threshold being invisible, refusals under the lease, a paused stage that
  reads never wait for, the owner's other write waiting while another owner
  never does, renewal through a long hold, a lost lease, and cancellation
  releasing the lease at once.
- **`internal/store/topics_test.go`**, **`topic_lease_test.go`**,
  **`topic_live_test.go`**: the store's staging, publish and lease primitives,
  waiting, abandonment and the clock rules, and the liveness of staged rows.
- **`internal/store/topic_read_test.go`**: owner scoping, the usage
  statement's plan, the one snapshot, the read-only form against an
  absent, pre-015 and unreadable database, and that errors never hold
  the owner.

- **`cmd/recall/topic_test.go`**: add's positionals, `--values-file` and
  standard input, NUL splitting and the add table; the table and `--json` renderings, the
  errors on stderr with nothing on stdout, the fixed parse texts, the
  group help and the absent disabled-mode warning.
- **`cmd/recall/topic_order_test.go`**: the pre-tier-2 order (the first
  error wins, an unreadable `--values-file` included), that an edit to `topics.yaml` shows on the next call, and
  the state directory's effects (latch unset, no database created).
- **`cmd/recall/rejection_topic_test.go`**: the Topic keep-rule's rows
  for tier-1 rejections and that later errors and successes write none.
- **`cmd/recall/secrets_readers_test.go`**: the Topic commands as secrets
  readers in a connector deployment and under a config error, and as
  non-readers in open mode.
- **`internal/mcp/topics_add_test.go`**: `recall_topic_add`'s schema and
  description, the array-of-strings decoding byte for byte, the wrong-type
  text for `values`, success JSON, and the caller header over HTTP.
- **`internal/mcp/topics_schema_test.go`** and the `internal/mcp`
  registration, enforcement, recording and panic tests: the advertised
  schema and description, the schema texts and their choice order, the
  raw decoding byte for byte, bare rendering, the redacted `mcp_schema`
  rows and the absent `mcp_handler` rows, the tool list's order and the
  panic guard.
- **`cmd/recall/serve_topic_closure_test.go`**: serve's closures over a
  real store with only the database probe bound, and the stdio bridge's
  tool list in `cmd/recall/mcpstdio_protocol_test.go`.
- **`test/acceptance/topics_identity_test.go`**: the caller roster on the
  real binary and the served tool, in an enforced deployment and in every
  other state; that every refusal cause returns the same bytes; that
  message-visibility settings change no outcome; and the admin secret as
  an owner and across a rotation.
- **`test/acceptance/topics_parity_test.go`**: the usage figures, the
  `--help` text against the tool description and the advertised schema,
  raw owner decoding, the stdio bridge's tool list, and that Topic calls
  are served while queries are not, over serve's Streamable HTTP and the
  stdio bridge as well as the CLI.
- **`test/acceptance/invocation_log_cli_rows_test.go`**,
  **`mcp_invocation_log_test.go`**, **`mcp_stdio_dispatch_test.go`**,
  **`mcp_stdio_test.go`** and **`secrets_never_exposed_test.go`**: the
  Topic rows of the rejection records, the bridge's no-declaration
  refusal row, the stdio dispatch and the never-exposed sweep.
- **`testkit/topicrunner_test.go`**: the Topic runners' MCP argument
  mapping and the cross-surface equivalence check.
- **`testkit/topic_launch.go`**: every Topic process testkit launches writes
  `RECALL_TOPIC_TX_LOG`, and the launching test's cleanup checks the merged
  record against the row budget, the vector limits and the 150 ms spacing.

Usage figures are set in tests by `testkit`'s usage-only owner seed
(`testkit/topic_usage_seed.go`), which writes an owner record's
counters directly.
