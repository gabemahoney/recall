# Topics

A Topic is a named list of text values that one bot keeps in recall. Topics are
separate from messages: no message read, message write or message worker
touches them, and message search never returns Topic data. They are unrelated
to the `topic_summary` field of message results, which is a chunk's summary.
What status shows of Topics is in [Topic block](status-callers.md#topic-block);
the design is in [the Topics architecture](../architecture/topics.md).

| Operation | CLI | MCP |
|-----------|-----|-----|
| Store values | [`recall topic add`](topic-writes.md#recall-topic-add) | [`recall_topic_add`](topic-writes.md#recall_topic_add) |
| Remove values | [`recall topic remove`](topic-writes.md#recall-topic-remove) | [`recall_topic_remove`](topic-writes.md#recall_topic_remove) |
| Delete a Topic | [`recall topic delete`](topic-writes.md#recall-topic-delete) | [`recall_topic_delete`](topic-writes.md#recall_topic_delete) |
| Give a Topic more keys | [`recall topic alias-add`](topic-writes.md#recall-topic-alias-add) | [`recall_topic_alias_add`](topic-writes.md#recall_topic_alias_add) |
| Take keys away | [`recall topic alias-remove`](topic-writes.md#recall-topic-alias-remove) | [`recall_topic_alias_remove`](topic-writes.md#recall_topic_alias_remove) |
| Combine two Topics | [`recall topic merge`](topic-writes.md#recall-topic-merge) | [`recall_topic_merge`](topic-writes.md#recall_topic_merge) |
| Read a Topic back | [`recall topic get`](topic-reads.md#recall-topic-get) | [`recall_topic_get`](topic-reads.md#recall_topic_get) |
| Search values by text | [`recall topic search`](topic-reads.md#recall-topic-search) | [`recall_topic_search`](topic-reads.md#recall_topic_search) |
| List Topics | [`recall topic list`](topic-reads.md#recall-topic-list) | [`recall_topic_list`](topic-reads.md#recall_topic_list) |
| Read usage and limits | [`recall topic usage`](topic-reads.md#recall-topic-usage) | [`recall_topic_usage`](topic-reads.md#recall_topic_usage) |
| List owners (admin) | [`recall topic owners`](topic-reads.md#recall-topic-owners) | [`recall_topic_owners`](topic-reads.md#recall_topic_owners) |

What Topics hold, and the keys, values, input limits, caps and bounds, are in
[Topic data](topic-data.md).

## `recall topic`

The group for the Topic commands. With no subcommand it prints the group help
and exits 0. A name that is not a subcommand, with or without arguments or a
flag error after it, is the `cli_parse` rejection

```
recall: topic: unknown subcommand (want one of: add, remove, delete, get, search, list, usage, alias-add, alias-remove, merge, owners)
```

which lists the subcommands, never the name given.

## What every Topic command shares

These hold for every Topic command and tool unless its section says
otherwise.

- **Caller and target.** The caller is the global `--principal` or
  `--principal-env` flag on the CLI and the `X-Recall-Principal` header on MCP
  ([Caller declaration](surfaces.md#caller-declaration)). `--owner <id>`
  (`owner`) is admin only, and then required: the poster ID of the bot whose
  Topics the call acts on, for example `work:U0EXAMPLE01`. It need not be known
  to recall. Any other caller that supplies it, empty or its own identity
  included, is refused. A read given a cursor needs no `owner`.
- **`--intent <text>`** (`intent`): why the call is made, recorded only in the
  query log, with no effect on results.
- **A flag given with an empty value counts as supplied**: `--owner ""` is a
  supplied `owner`.
- **Output.** `--json` prints exactly the object the MCP tool returns, plus one
  final newline. No result carries a position, timestamp, internal ID or
  request id. Exit codes are `0` on success, a missing Topic included, and `1`
  on any error, which prints `recall: <text>` on stderr and nothing on stdout.
- **Parse errors** are `cli_parse` rejections with fixed texts that never hold a
  token from the command line, the flag named being the defined one:

  ```
  recall: topic <command>: unknown flag; a value that begins with "-" goes after "--"
  recall: topic <command>: flag --<name> needs a value
  recall: topic <command>: invalid value for flag --<name>
  recall: topic <command>: cannot parse the flags
  recall: topic <command>: too many arguments
  ```

  `too many arguments` applies to the commands with a fixed number of
  arguments. The global caller-flag rules and an empty `--state-dir` refuse as
  for every command.
- **Refusals** are the [catalogue](#errors) rows marked for the command, the
  earliest first. They are the same bytes on both surfaces from tier 2 on, are
  not rejections and write no `invocation_log` row; only the parse errors do,
  with names and `[redacted]` only (see the
  [evidence contract](../operator/query-log.md#the-invocation-log--evidence-contract)).
- **Secrets file.** In a connector deployment or under a config problem the CLI
  reads the secrets file on every call, and a rejected or insecure file writes
  its one line first on stderr, with admin disabled and the outcome otherwise
  unchanged ([Secrets file states](../operator/secrets.md#secrets-file-states)).
- **Availability.** No model upgrade, down chunker, missing ingest source,
  unhealthy connector or down embedder refuses a Topic call, apart from
  semantic and hybrid search (tier 6). Those searches also refuse while
  [semantic search is off](../architecture/semantic-search.md#semantic-search-switch),
  after earlier-tier checks. Lexical search and writes remain available. See
  [Topic availability](../operator/availability.md#topic-availability).
- **MCP results and the caller** follow
  [What every tool shares](mcp.md#what-every-tool-shares): no tool takes an
  identity parameter, and each result is byte-identical to the command's
  `--json` without its final newline.
- **MCP schemas** are hand-written and declare property types only: every
  property is optional in the schema, there is no enum, length or format, and
  unknown properties are refused. The other rules are enforced by the call.
  Schema failures get the texts in
  [Argument validation](mcp.md#argument-validation), and strings are decoded
  raw there.
- **MCP refusals** are tool errors whose text is the bare catalogue text, with
  no tool-name prefix, no request id and no echo of what was submitted: the
  CLI's text without `recall: `.
- **MCP tool descriptions** are the command's long help: the parameters, the
  outcomes or result, the input rules, the refusals in tier order, any staging
  note, that Topics are private to their owner and readable by admin, and that
  they are unrelated to `topic_summary`.

## Owners

Every Topic belongs to exactly one owner: the caller's poster ID, as declared.
Owners never interact. Two callers that declare the same identity share one
owner and its caps, and a bot on two connector instances is two owners. Admin
owns no Topics.

Topics are private to their owner: a bot reads only its own. Admin reads and
acts on one owner's Topics at a time, naming it with `owner`, and can read,
modify and delete any owner's Topics. An admin read of a target reads it as the
owner would (`list`'s `usage` describes the target), and a well-formed but
unknown target reads like a bot with no Topics, with no refusal telling the two
apart. [`recall topic owners`](topic-reads.md#recall-topic-owners), admin only,
lists the owners that hold Topics.

## Who the caller is

The same classification applies on both surfaces:

| Deployment state | Admin secret | Accepted bot | Anyone else, or no declaration |
|------------------|--------------|--------------|--------------------------------|
| Open mode (no connectors) | refused | refused | refused |
| Connector deployment, enforced | admin | owner | refused |
| Connector deployment, disabled (`enforce: false`) | admin | owner | refused |
| Connector deployment, `visibility.yaml` missing | admin | owner | refused |
| Config problem (one-shot CLI only; serve does not start) | admin | refused | refused |

An accepted bot is a well-formed poster ID of a configured instance that is a
known poster, not gone, and a bot or listed in `human_callers`. Topics are
scoped by owner, not message visibility, so grants, denies, memberships,
`membership_max_age` and `enforce` change no outcome, and a missing
`visibility.yaml` does not refuse an accepted bot. Open mode refuses every
caller because it does not tell callers apart. A wrong admin secret is an
unknown caller.

## Who reads what, and when

`recall serve` classifies MCP callers against the deployment, admin secret and
`topics.yaml` it read at start, so a change to `connectors.yaml`,
`visibility.yaml`, the secrets file or `topics.yaml` reaches the Topic tools at
serve's next start. A one-shot `recall topic` call resolves all of them on
every invocation. Both give the same outcome for the same state.

## Errors

A refused call reports one error, the earliest that applies. Tier 1 differs by
surface; every text from tier 2 on is the same bytes on both. No text repeats
what was submitted: the same text answers every owner, the declaration is never
echoed, and the numbers in a text are recall's own (the call's counts and
sizes, the configured limits, the current use; `<i>` is 0-based). The one
exception is an invalid search mode, quoted as submitted.

| Order | Text | When | Commands |
|-------|------|------|----------|
| 1 | The CLI parse texts and MCP [schema texts](mcp.md#argument-validation) | Arguments or flags are invalid | All |
| After 1 (CLI only) | The `topics config "<state-dir>/topics.yaml" invalid: …` line ([`topics.yaml`](../operator/topics-config.md)); the [`RECALL_QUERY_LOG`](surfaces.md#cli-recall) message | The configuration is invalid | All |
| After 1 (CLI only) | `topic <command>: --values-file: cannot read the input` (`--aliases-file` for the alias commands); names the flag only, never the path, whether the input was `-`, or any content | The file cannot be opened or read (a missing path, a directory, a read error) | The four list writes |
| 2 | `database unavailable` | An existing database cannot be opened or read | All |
| 3 | `accepted caller identity required` | The caller is neither an accepted owner nor admin, for every cause: nothing declared, an unknown poster, a wrong secret, open mode, a config problem | All |
| 4 | `admin caller required` | A non-admin supplied `owner`; a non-admin called `owners`; a bot presented an [admin's cursor](pagination.md#cursor-binding) | All |
| 4 | `owner required: name the bot whose Topics this admin call acts on` | Admin supplied no `owner` to a write or `usage`, or neither `owner` nor a cursor to `get`, `list` or `search` | All but `owners` |
| 5 | `cursor is exclusive with fresh-query parameters; remove: <names>` | A cursor beside a fresh parameter; the first tier 5 check, [by MCP name](pagination.md#cursor-exclusivity) | `get`, `list`, `owners`, `search` |
| 5 | `cursor: not valid for this call; re-issue the call without a cursor` | Every [unusable Topic cursor](pagination.md#malformed-or-version-mismatched-cursor) | `get`, `list`, `owners`, `search` |
| 5 | `text: required; use recall topic get or recall_topic_get to retrieve a Topic in full` | A fresh `search` with no `text`, or one empty or only whitespace | `search` |
| 5 | `text: not valid UTF-8` | A fresh `search` `text` is not valid UTF-8 | `search` |
| 5 | `text: <n> bytes exceeds the 8000-byte limit for semantic and hybrid search` | `text` over 8,000 bytes and the effective mode (given, else the default) is `semantic` or `hybrid`; never for `lexical` or an invalid mode | `search` |
| 5 | `into_key: required`; then `into_key: empty after trimming whitespace`, `into_key: not valid UTF-8`, `into_key: contains a control or format character` | Merge's `into_key`, in that order | `merge` |
| 5 | `from_key: required`; then the same three texts for `from_key` | Merge's `from_key`, after every `into_key` check | `merge` |
| 5 | `key: required` | No key | `add`, `remove`, `delete`, fresh `get`, both alias commands |
| 5 | `key: empty after trimming whitespace`; `key: not valid UTF-8`; `key: contains a control or format character` | The key, in that order ([Keys and aliases](topic-data.md#keys-and-aliases)) | Every command with a key, `search`'s `--key` included |
| 5 | `values: none given` / `aliases: none given` | No value or alias from arguments and file | The four list writes |
| 5 | `values[<i>]: empty`; `values[<i>]: not valid UTF-8`; `values[<i>]: contains U+0000` | The lowest position with a bad value, in that order | `add`, `remove` |
| 5 | `aliases[<i>]: empty after trimming whitespace`; `aliases[<i>]: not valid UTF-8`; `aliases[<i>]: contains a control or format character` | The lowest position with a bad alias, in that order | Both alias commands |
| 5 | `mode "<m>": not a Topic search mode (want one of: lexical, semantic, hybrid)` | A fresh `search` `mode` is none of the three, the empty string included; `<m>` Go-quoted | `search` |
| 5 | `k: must be >= 1 (got <n>)`; `k: must be <= 1000 (got <n>)` | A fresh `k` out of range | `get`, `list`, `owners`, `search` |
| 5 | `max_total: must be >= 1 (got <n>)` | A fresh `max_total` below 1 | `get`, `list`, `owners`, `search` |
| 5 | `owner: not a well-formed caller identity` | Admin's `owner` is not a poster ID, the empty value and the admin secret included | All but `owners` |
| 5 | `owner: not accepted by this operation` | Admin supplied `owner` | `owners` |
| 6 | `semantic search is off: no embedder is configured; browse and lexical are served; to turn it on, install an embedder and set semantic_search: on in model_config.yaml` | Semantic or hybrid `search`, including default mode and continuations, while semantic search is off. After tier 5, before any backend resolution, probe or model read | `search` |
| 6 | `embedding backend unavailable` | Semantic or hybrid `search` after every tier 5 check: embedder probe down, an embed call ending as unavailable, no recorded current Topic model, serve with no resolved embedder, or a CLI that cannot resolve one. No probe-timeout suffix | `search` |
| 7 | `values: <n> bytes in this call exceeds the 1048576-byte per-call limit` | The [per-call byte limit](topic-data.md#topic-input) (`aliases:` for the alias commands) | The four list writes |
| 7 | `values: <n> items in this call exceeds the 500-item per-call limit; split into separate calls` | More than 500 supplied items, duplicates and no-ops included (`aliases:` likewise) | The four list writes |
| 7 | `key: <n> bytes exceeds the <limit>-byte key limit` | The call creates the Topic and its key is over `max_key_bytes` | `add` |
| 7 | `values[<i>]: <n> bytes exceeds the <limit>-byte value limit` | A new value over `max_value_bytes`, checked before the bound for the same value | `add` |
| 7 | `values[<i>]: <size> bytes with the Topic's keys exceeds the 8000-byte embedding bound` | A new value over [the embedding bound](topic-data.md#the-embedding-bound) | `add` |
| 7 | `aliases[<i>]: <n> bytes exceeds the <limit>-byte key limit` | A new alias over `max_key_bytes`, the lowest position | `alias-add` |
| 7 | `aliases: <size> bytes with the Topic's keys exceeds the 8000-byte embedding bound` | The call adds a key and fails [the alias-add bound](topic-data.md#the-alias-add-bound) | `alias-add` |
| 7 | `from_key: <size> bytes with the merged keys exceeds the 8000-byte embedding bound` | Two different existing Topics fail [the merge bound](topic-data.md#the-merge-bound) | `merge` |
| 8 | `aliases[<i>]: already a key of another Topic; merge the two Topics instead` | An alias is a key of another of the bot's Topics, in any casing, the lowest position | `alias-add` |
| 8 | `aliases: removing every key of the Topic is not allowed; delete the Topic instead` | The call would leave the Topic with no keys | `alias-remove` |
| 9 | `Topic cap reached: <n> of <limit> Topics; delete or merge Topics to make room` | The call creates a Topic at the Topic cap | `add` |
| 9 | `value cap reached: <n> of <limit> values` | The new values would pass `max_values` | `add` |
| 9 | `storage cap reached: <n> of <limit> bytes` | The new bytes (a created Topic's key included) would pass `max_storage_bytes` | `add`, `alias-add` |
| After every other check (no tier) | `text: too long for the embedding backend; shorten the query` | A semantic or hybrid query refused whole by a single-input embed call with status 400, 413 or 422; never truncated. Every other embed failure, status 0 or a malformed answer included, is tier 6 | `search` |

Within tier 5, a fresh read checks `text`, `key`, `mode`, `k`, `max_total` and
`owner`, in that order; a list write checks the key, then the values or
aliases, then `owner`; merge checks `into_key`, `from_key`, then `owner`. A `k`
or `max_total` beyond the signed 64-bit range is a tier 1 error with each
surface's own text ([Defaults and limits](pagination.md#defaults-and-limits)).

`accepted caller identity required` mentions neither admin nor any owner. Topic
calls never use the message gate's `caller identity missing`,
`caller not recognized` or `visibility config missing`.

## Topic query logging

With the query log on, each Topic call that passes the caller-identity check
writes one `query_log` row and one `topic_query_log` companion row, on the CLI
and MCP. Each page, a cursor continuation included, is a separate logged call.
The companion names the operation (the tool name without `recall_`) and holds
submitted keys and aliases; a fresh search also records its text in
`query_log`. Topic rows are exactly the rows with a companion; message rows have
none.

Successes and refusals at tiers 4 to 9 are recorded, with the actual error text
as `refusal_reason`. Values, `owner` text, cursor text and the declaration never
enter a Topic log row, and Topic calls write no `query_results` rows. `intent`
is trimmed; whitespace-only is SQL NULL.

No query-log row is written when capture is off (`RECALL_QUERY_LOG=off`), at
tiers 1 to 3, for a database failure (one after classification included), for
admin under a deployment config error, or when an invalid `topics.yaml` or
query-log switch stops the CLI call. A CLI call never creates a database only
for logging: a successful add may log into the database it created for its
work, and a refused call cannot log into a database that same call created.
Tier 1 rejections follow the names-only
[`invocation_log` evidence contract](../operator/query-log.md#the-invocation-log--evidence-contract).
A failed log write never changes the response.

A refusal for either per-call limit records `{}` for its key and alias
parameters. In an approved deviation from the submitted-alias rule, alias input
over either the byte or the item bound makes **any otherwise-loggable refusal**
record `{}`, an earlier tier 4 or 5 refusal included: input beyond either bound
is counted and validated but not retained, because bounded memory takes
precedence over logging pathological input. The error text, tier and limits are
unchanged, within-bound aliases are logged as usual, and no extra row is
written. Embedding-bound refusals keep their parameters.

Columns, parameter encoding, privacy and inspection are in
[Query log](../operator/query-log.md).

## Topic write results and retries

All six writes report state at that attempt's atomic completion. CLI JSON and
both MCP transports expose exactly these fields:

| Write | Result |
|-------|--------|
| Add | Only `outcomes`; each entry is `stored`, meaning the exact value is live in the addressed Topic. |
| Remove | Only `outcomes`; each entry is `not_stored`, including an already-absent value or missing Topic. |
| Delete | Only `state`, equal to `absent`, including an already-missing Topic. |
| Alias add | Only `outcomes`; each entry is `set` when its folded key belongs to the addressed Topic. A missing addressing Topic gives `not_set` for every input: the addition was not achieved. |
| Alias remove | Only `outcomes`; each entry is `not_set`, including a missing addressing Topic. Keys of another Topic are untouched. |
| Merge | Only `outcome`, equal to `merged` when both keys currently identify the same live Topic; otherwise `not_found` with `missing` equal to `into_key`, `from_key` or `both`. Omit `missing` for `merged`. |

List results have one entry per supplied item in input order, duplicates
included with their first occurrence's state. CLI text prints only
`POSITION`/`OUTCOME` rows for list writes, `state: absent` for delete, and
`outcome` plus any `missing` line for merge. Successful missing results exit 0
and are not tool errors.

Results carry no historical fields (`created`, `found`, `deleted`,
`values_removed`, `values_moved`, `values_collapsed`, `keys_moved`), no
added-versus-existing or duplicate distinction, and no `same_topic` outcome. No
request ID, receipt, retention period or replay cap exists; query-log IDs do
not identify a replayable write or recover a lost outcome.

Each attempt rechecks authorization and resolves keys in the owner's current
state. Concurrent complete writes have a valid serial order, and a later write
can change a reported state at once. With relevant state unchanged, an
unchanged repeat returns identical results without extra values, key changes,
usage charges or embedding work. After an intervening writer, a retry may have
to reassert its state under the ordinary conflicts, caps and last-key checks. A
reused key addresses its current Topic. Add can recreate a missing Topic with
the supplied values; remove, delete and the alias writes never create one.
Last-value removal still deletes the Topic. Removing an addressing alias leaves
the surviving Topic, and repeating through that now-missing key reports
`not_set` without touching a key assigned elsewhere.

After a connection-level failure the stdio bridge retries each of the six
writes once, with unchanged arguments and declaration; never an ordinary tool
refusal or caller cancellation, and a second failure returns the unavailable
error ([`recall mcp-stdio`](mcp.md#recall-mcp-stdio)). Direct CLI and HTTP MCP
callers can repeat unchanged arguments under the same contract. Death before
commit leaves no visible write; death after commit permits confirmation or
reassertion. Exhausted retries do not prove that neither attempt committed and
cannot recover what either changed.

Serve ties all six writes to their HTTP request: the request's end cancels
unfinished work, and abandoned staged add, remove, alias-add and merge work
publishes nothing. Lease release, expiry and recovery still govern waiting
writes, and a retry uses the same lease checks
([Large adds](topic-writes.md#large-adds)).
