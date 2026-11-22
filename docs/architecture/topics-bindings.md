# Topics: usage, descriptions, bindings and query logging

Part of the [Topics design](topics.md), which indexes every section. The usage read, the shared descriptions, the CLI and MCP bindings and the shared query-logging step.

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

The six figures and their limits are in
[`recall_topic_usage`](../reference/topic-reads.md#recall_topic_usage); for an
admin call they describe the target owner. No Topic result carries a request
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

The six write shapes, their vocabulary and the retry rules are in
[Topic write results and retries](../reference/topic-overview.md#topic-write-results-and-retries).
Core results describe the state at the attempt's atomic completion, and no
surface reconstructs historical effects from store counters. Concurrent complete
writes must admit a valid serial order.

Merge confirms `merged` only when both supplied keys currently resolve to the
same live survivor, including retained deferred relationships, complete inline
source retirement and completed deferred cleanup (§23). Missing keys report
`not_found`; reassigned keys resolve to their new live Topics and follow the
ordinary merge checks and effects. Physical source records are retired when
work permits and never retained as receipts.

## 7. The CLI binding

`recall topic` (`cmd/recall/topic.go`) parses, calls core's state-directory
forms and renders. It checks no identity, emptiness or well-formedness: every
rule from tier 2 down is core's, so the CLI and MCP texts cannot differ. The
commands, flags, parse texts, tables and exit codes are in
[topic-overview.md](../reference/topic-overview.md),
[topic-writes.md](../reference/topic-writes.md) and
[topic-reads.md](../reference/topic-reads.md).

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

`add` and `remove` read their `--values-file`, and `alias-add` and
`alias-remove` their `--aliases-file`, between steps 3 and 4 (below); `delete`
has no such step. The resulting fault order is in
[Errors and tiers](topics-callers.md#3-errors-and-tiers). The enforcement latch
stays unset. An operation may create an empty migrated database before a late
refusal; that call cannot log into the database it created. A late refusal may
log into an existing database (§24). Read-only opens may leave empty
`-shm`/`-wal` files. The one-shot CLI runs no clean-up: the rows a remove or
delete leaves are reclaimed by a serve (§20).

### `topics.yaml`

`recall serve` loads `topics.yaml` once, at start. A one-shot Topic call loads
it on every call, at step 2, with nothing cached, so an edit or a deletion
shows on the next call. The loader (`config.ReadTopicsConfig`) is pure: it
reads only the file, never a database, an environment variable or the
embedder. No other command reads the file, and status never reports it. The
keys, defaults, problem classes and error line are in
[`topics.yaml`](../operator/topics-config.md).

- **Decoding.** The file is walked strictly as a YAML node tree in
  `connectors.yaml`'s and `visibility.yaml`'s house style, and the defaults are
  spelled only in `internal/config`.
- **The bound.** `max_key_bytes + max_value_bytes + overhead` must not exceed
  the embedding bound B. B and the overhead are core constants
  (`core.TopicEmbeddingBound`, `core.TopicEmbeddingOverhead`); config cannot
  import core, so it keeps a pinned copy (`config.TopicsEmbeddingBound`,
  `config.TopicsEmbeddingOverhead`) and a test holds the two equal.

An invalid file on a Topic call is the typed error printed as `recall:
<line>` with nothing else read. Like every Topic error from step 1 on, it
carries no rejection class, so it writes no invocation-log row.

### The admin secret

The secret is loaded on every call, at step 5. A Topic command is a
secrets-file reader in a connector deployment and under a config error,
and reads nothing in open mode
([secrets.md, Who reads it](../operator/secrets.md#who-reads-it)). A rejected
or insecure secret writes its one fixed line first
on stderr, ahead of any refusal, and admin stays disabled; stdout and the
exit code are what they would be without it. A Topic call never writes
the disabled-mode warning.

### Add's and remove's value input

`add` and `remove` feed core's one value accumulator (`core.TopicValueInput`)
with the positionals after the key, then the content of `--values-file` (`-` is
standard input). `alias-add` and `alias-remove` use the same reader with
`--aliases-file` and `core.NewTopicAliasInput`, the accumulator's alias mode,
which computes the key pipeline facts (§12) as the bytes arrive. Core's
accumulator, not the binding, computes every value and key fact, so the CLI and
MCP agree on the same bytes; the bindings never trim, repair or fold. The
caller-facing input contract, NUL splitting included, is
[Topic input](../reference/topic-data.md#topic-input).

- **Streaming.** The file is read in fixed-size chunks and handed to the
  accumulator as it goes; the binding never holds the whole input, and the
  accumulator drops retained bytes and per-item records once either call
  limit is passed, so memory does not grow with the input. Byte and item
  totals and every item's validation still run, so refusals retain their
  true totals, positional order and tier precedence. The limits are the
  shared-core constants `TopicPerCallLimit` and `TopicPerCallItemLimit`;
  bindings enforce no separate limits and configuration adds no setting. A
  multi-byte rune cut by a chunk end is judged whole.
- **The unreadable-file text** is in the
  [error catalogue](../reference/topic-overview.md#errors), and its place before
  tier 2 in [Errors and tiers](topics-callers.md#3-errors-and-tiers), so a run
  with no readable input never reaches the database. It writes no
  invocation-log row.
- **No signal handling.** The command installs no handler: a staged add,
  remove or alias add killed mid-way leaves its lease to expire (§9). A killed
  remove leaves every value live, and a killed alias add leaves every key as
  it was.

### The reads' flags

The binding decides nothing about the read flags:

- **Presence.** A flag counts as supplied whenever it is given (`Changed`),
  `--cursor ""` and an empty key included, and core's presence tracking does
  the rest: the defaults, the ranges, the cursor's validity and exclusivity
  are core's, so both surfaces give the same texts. `owners` parses `--owner`
  only so that core refuses it.
- **Integers.** `--k` and `--max-total` are signed 64-bit flags. A value that
  does not parse as one is pflag's invalid-value error, a tier-1 `cli_parse`
  text that names the flag and no value. A value that parses reaches core
  whole, so range texts are tier 5 and identical on both surfaces. MCP refuses
  the same input at its own schema (§8): that difference is the tier-1
  exemption from parity.
- **Search's `--mode`** is passed through unjudged, `--mode ""` included: the
  mode rules, the 8,000-byte text limit and the tier-6 refusals are core's
  (§21). Search reads the [semantic-search switch](semantic-search.md#semantic-search-switch)
  leniently once per invocation and passes it as a Topic option.

### Parse texts and rendering

No Topic parse text holds an argv token: the group replaces pflag's prose with
fixed texts. Missing merge arguments reach core with their presence flags
unset. The texts, output and exit codes are in
[topic-overview.md](../reference/topic-overview.md#recall-topic); `--json`
prints `core.EncodeTopicResult`'s bytes plus one newline.

### Rejection records

A tier-1 Topic rejection is recorded under its own keep-rule, which keeps
only recall's own names and never a token the caller typed. The rule, the
unknown-subcommand row and the tiers that write no row are in
[Recorded deviation: caller declaration](engineering-best-practices.md#recorded-deviation-caller-declaration),
beside the unknown-name rule it runs ahead of.

## 8. The MCP binding

The binding (`internal/mcp/topics.go`) decodes arguments, checks their shape,
takes the caller from the request header, calls the closure and renders. Like
the CLI binding it checks no identity, emptiness or well-formedness: every rule
from tier 2 down is core's. The tools and their schemas are in the
[reference](../reference/topic-overview.md); what every tool shares is in
[mcp.md](../reference/mcp.md#what-every-tool-shares).

### Registration

The Topic tools are registered through the canonical tool list (`toolNames`),
the one source of `tools/list` for serve and the `recall mcp-stdio` bridge,
appended after the message and poster tools in operation order (usage, add,
remove, delete, get, list, owners, search, alias add, alias remove, merge),
which makes twenty tools in all. Each description is core's, byte for byte
(§6). Each input schema is hand-written, types only
([Argument validation](../reference/mcp.md#argument-validation)), with
`additionalProperties: false` and its properties in documented order. Remove
shares add's schema constant, and the alias tools share `topicAliasInputSchema`; search and
merge have `topicSearchInputSchema` and `topicMergeInputSchema`.

The closures (`Deps.TopicUsage` to `Deps.TopicMerge`) are required like every
other closure, so an assembler that omits one fails at construction. The
handler runs behind the same panic guard as every tool. A call runs in this
order: the schema check, the raw decode, the caller from the request header
(never an argument, as for every tool), the closure, the render.

### Raw decoding

Every string argument is decoded from the raw argument bytes by a scanner in
`topics.go`, without repair: invalid UTF-8 inside a string reaches core as
received, an unpaired surrogate escape becomes its three generalized UTF-8
bytes, a valid surrogate pair and every other escape decode as usual, and
U+FFFD is never introduced. Arrays of strings (`values`, `aliases`) are decoded
the same way, element by element; an element that is not a string is the wrong
type, so no element is dropped or coerced. The elements feed the accumulator
mode the CLI feeds, so positions, the per-call limit and every value or key
rule are core's. A property is supplied whenever it is present, the empty
string included; absent, empty or `null` arguments are the empty object.

An integer property (`k`, `max_total`) is read from the number's own text,
parsed exactly as a signed 64-bit integer, so the largest value arrives without
the loss a float64 decode would cause and a fraction or an exponent is not an
integer.

The reason is parity. Core rejects the same bytes with the same tier-5 error at
the same position whichever surface carried them, and the CLI receives bytes
unrepaired. `encoding/json` replaces both kinds of bad input with U+FFFD, which
would let a malformed value through as a different, valid one on MCP only.

### Schema errors

The schema check is the existing validator in a Topic mode: it decides each
violation from the structure of the argument object, never from the schema
library's prose, which can quote values. The one violation it reports, and its
fixed text, are in [Argument validation](../reference/mcp.md#argument-validation).

They are tier 1: they belong to the binding, not the catalogue, and no closure
runs on one. They are `mcp_schema` rejections; the row keeps the argument
object's property names in object order and replaces every value with
`core.CallerPlaceholder`, or is the placeholder alone when the arguments are
not an object. A Topic tool has no handler-stage raise site before its closure,
so it writes no `mcp_handler` row, and as a registered name it never writes an
`mcp_dispatch` row
([query-log.md, The invocation log — evidence contract](../operator/query-log.md#the-invocation-log--evidence-contract)).

### Rendering

A Topic error from tier 2 down renders bare: its catalogue text as the tool
error, with no tool-name prefix and no request id. An error that is not a Topic
error renders as `database unavailable`, never with its own prose. A success is
`core.EncodeTopicResult`'s bytes as the one text content, beside the same
result as structured content. The structured content is those bytes themselves
(a `json.RawMessage`), not the result value: the SDK marshals a value with HTML
escaping, which would turn a get value holding `<`, `>` or `&` into something
other than the text.

### The request-end tie

go-sdk runs a tool call on a context detached from the HTTP request, so a
dropped POST would not cancel it, and serve has no event store to resume a
result written to a request that has ended. For the Topic write tools
(`topicWriteToolNames` in `internal/mcp/requestend.go`: the six writes) serve
therefore ties the call's context to the POST's own: the moment the request
ends before the result is written, the call is cancelled and a staged write
(add, remove, alias add or merge) abandons its stage and releases its lease
(§9). Delete and alias remove are one transaction and hold no lease; their
contexts are tied the same way, with no stage to abandon.

The mechanism has two halves. `trackRequestEnd` wraps serve's HTTP handler: it
first deletes any `X-Recall-Request-End` header the client sent, then for a
POST sets it to a fresh random token and records the request context under it
until the handler returns. `cancelOnRequestEnd` wraps the Topic write handlers,
reads the token from the request's header map and ties the call context to the
recorded one. A client header can neither trigger nor suppress the tie. Every
other tool is untouched, and a call that arrives with no token (an in-memory
transport) is not tied. The reads, search included, change nothing and hold no
lease, so they are not in `topicWriteToolNames`.

The `recall mcp-stdio` bridge cancels its forwarded call when its client closes
stdin, and a killed bridge drops its HTTP connection, which this tie notices.
The bridge's retry rules are in
[Topic write results and retries](../reference/topic-overview.md#topic-write-results-and-retries).
Every attempt resolves keys and authorization again in current owner state; no
request ID, receipt or retained source record recovers historical effects. The
request-end token and query-log IDs (§24) are internal bookkeeping, not replay
identities. Lease checks, abandonment, renewal, expiry and recovery still apply
to each attempt (§9).

### Classification and the snapshot

Serve classifies MCP callers against the deployment and admin secret it
resolved and loaded at start, and reads the `topics.yaml` snapshot it took at
start, so an edit to `connectors.yaml`, `visibility.yaml`, the secrets file or
`topics.yaml` reaches Topic calls at the next start. A one-shot CLI call
resolves them on every call (§1, §7). Both give the same outcome for the same
state; the difference is when a change is seen.

### Availability

Serve builds the eleven Topic closures beside the query closure with the
store, the start-time deployment, the Topics snapshot and the database probe.
Search also receives the runtime's retained startup semantic-search choice, raw
embedder and embedder probe. Core checks the switch for semantic and hybrid
after every earlier tier, before consulting embedding inputs (§25). It never
re-reads the file; the CLI reads per invocation. No closure
attaches the message availability gate, the ingest gate or the embedder gate
(§4). With the database probe down every Topic call gets exactly `database
unavailable`. No message-side condition bears on Topic data: a model upgrade, a
down chunker or a missing ingest source says nothing about whether a bot's
Topics can be read, and refusing on one would take away a read that is safe.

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
[Query log](../operator/query-log.md) owns column,
encoding and inspection details.

A CLI call records original database existence before classification or an operation
can open a writer. Its own read work stays read-only. For logging it reuses
an operation's writer, or opens a writer only for a database that existed
at entry. Successful work that created a database may log there, but a
refusal may not. This prevents logging from creating a database solely to
record a read or refusal, including a refused write that created an empty
database for its checks.

Over-bound alias input records `{}` for parameters, the approved deviation in
[Topic query logging](../reference/topic-overview.md#topic-query-logging),
because the accumulator has already discarded the excess bytes. The terminal
tier-less whole-query refusal (§25) is eligible for this same finalizer and its
privacy gates, despite having no numeric tier.

Every new operation or search mode extends the surface parity table in
`test/acceptance/topics_logging_test.go`.
