# Query log (`RECALL_QUERY_LOG`)

`recall` records every executed message query and every fresh-query refusal
in `recall.db` in the [state directory](setup.md#1-state-directory), except
a [config problem](connectors.md#invalid-or-missing-file) refusal. A fresh
query refused with `visibility config missing`, `caller identity missing` or
`caller not recognized` is one refused row with that `refusal_reason` and no
`query_results`; the caller's declaration is never stored. Refused message
continuations and annotates write no row. Poster and membership reads write
no `query_log` row, but their rejections reach `invocation_log`
([posters](../reference/posters.md#poster-availability-and-logging),
[membership](../reference/membership.md#membership-availability-and-logging)).

Fetch never writes `query_log` or returns `request_id`, successful or refused.
Its parse/schema and exposed-validation rejections (cursor exclusivity
included) use the existing invocation-log classes; caller refusals and
cursor decode failures write no row. Successful fetch IDs are not logged.
See [Fetch errors](../reference/fetch.md#errors) for the precise split.

Topic calls also write a `query_log` row and a `topic_query_log` companion
after the caller-identity check, including refusals at tiers 4 to 9 with
their error text. Each page gets its own row pair. The no-row cases and
refusal parameter exceptions are in
[Topic query logging](../reference/topic-overview.md#topic-query-logging).

Four tables hold the log: the three query tables below, plus
`invocation_log` for rejected invocations
([evidence contract](#the-invocation-log--evidence-contract)):

- `query_log`: one row per executed message query, fresh message refusal or
  logged Topic call: `id`, `request_id`, `timestamp`, `surface` (`cli`,
  `rest`, `mcp`, or `direct`; `rest` appears only on historical rows recorded
  before the REST surface was removed), the query `text`, the `intent` (the
  caller's natural-language question; SQL NULL when absent), `mode`,
  `filters_json`, `k`, `half_life_days`, `refused` / `refusal_reason`,
  `latency_ms`, `result_count`, and `has_more`. `filters_json` records a
  [poster filter](../reference/query.md#poster-filter) value as supplied,
  not the posters it resolved to.
- `query_results`: one row per delivered result envelope, keyed to its
  `query_log` row: `rank` (1-based delivery order), `item_id` (the envelope's
  smallest constituent item ID), and the final delivered `score`.
- `topic_query_log`: one companion per Topic `query_log` row:
  `query_log_id` (unique, referencing `query_log.id`), `operation` (the MCP
  tool name without `recall_`) and `topic_params_json` (a JSON object stored
  as SQLite TEXT). A `query_log` row with a companion is a Topic row; message
  rows have no companion, and Topic rows have no `query_results`.

## Topic columns and parameters

Every Topic row has a fresh `request_id`, entry-time Unix-seconds
`timestamp`, `surface`, entry-to-outcome `latency_ms`, and `refused`.
`refusal_reason` is the actual error text for a refusal and NULL on success.
Other columns follow these rules:

| Column | Topic contents |
|--------|----------------|
| `text` | Submitted fresh search text only, including an explicitly empty string; NULL when absent, on continuations and for other operations. |
| `intent` | Submitted intent trimmed of whitespace; NULL when absent or empty after trimming. It has no effect on results. |
| `mode` | Search only: effective mode after a validated plan (including a continuation); otherwise submitted mode or the default `semantic`. NULL for other operations. |
| `k` | Paginated reads only: the resolved page size once available; otherwise submitted `k` or the fresh-call default `100`. NULL for an unusable cursor with no submitted `k`, and for other operations. |
| `result_count` | On success, rows delivered on this page for get/list/owners/search, submitted values for add/remove, submitted aliases for alias-add/remove (including duplicates and not-found results), `0` for delete/merge, NULL for usage. Every refusal records `0`. |
| `has_more` | The page's value for paginated reads, `false` on a refused read; NULL for other operations. |
| `filters_json`, `half_life_days` | Always NULL. |

The companion's `topic_params_json` permits only `key`, `into_key`,
`from_key` and `aliases`, in that deterministic order. Strings retain their
submitted form, before trimming or folding; alias arrays retain order and
duplicates. Absent fields are omitted, explicitly empty strings and `[]` are
preserved. A valid cursor continuation supplies none of these and records
`{}`. JSON uses normal string escaping with HTML escaping off. Invalid UTF-8
bytes become U+FFFD in the log only; validation and returned errors are
unchanged. Values, `owner` text, cursor text and the declaration are never
recorded in Topic rows.

**Privacy implication.** Query and intent text, Topic keys, aliases and
search text are stored in cleartext, and log rows outlive the items and
Topics they name: treat the state directory as a durable record of every
search.

## The switch

| `RECALL_QUERY_LOG` value | Effect |
|--------------------------|--------|
| unset, empty, or `on` | Capture enabled (**default**). |
| `off` | Capture disabled: zero rows are written. |

The value is trimmed and case-folded (` off `, `On`); there is no CLI flag.
With `off` the response is byte-identical (a `request_id` is still minted);
only the rows are withheld. Any other value is an error:

```
RECALL_QUERY_LOG="maybe": unknown value (want "on" or "off")
```

`recall serve` fails it at startup and exits non-zero; a one-shot
`recall query` or `recall topic` command fails it at invocation (a
`recall topic` command reports an invalid `topics.yaml` first).

A log-write failure never changes a query or Topic response; it writes at
most one diagnostic line per failed write to serve's log or the one-shot
command's stderr, with no submitted text for a Topic call. In a supported
[read-only CLI state directory](setup.md#1-state-directory), unwritable rows
are dropped. Fresh queries still return request IDs; a continuation whose
originating row was dropped remains silent. Logging off suppresses capture
and these diagnostics.

## Inspecting the log

`sqlite3` against `recall.db` is the supported access path. Stop
`recall serve` first if you need a consistent read of a WAL database. The 10
most recent logged calls with their result counts:

```
sqlite3 "$RECALL_STATE_DIR/recall.db" \
  "SELECT datetime(timestamp,'unixepoch') AS ts, surface, mode, text, result_count
     FROM query_log
     ORDER BY id DESC
     LIMIT 10;"
```

The per-result ranks and scores for one request:

```
sqlite3 "$RECALL_STATE_DIR/recall.db" \
  "SELECT r.rank, r.item_id, r.score
     FROM query_results r
     JOIN query_log q ON q.id = r.query_log_id
    WHERE q.request_id = '<uuid>'
    ORDER BY r.rank;"
```

The ten most recent Topic calls and their operations:

```
sqlite3 "$RECALL_STATE_DIR/recall.db" \
  "SELECT datetime(q.timestamp,'unixepoch') AS ts, q.surface,
          t.operation, t.topic_params_json, q.result_count, q.refusal_reason
     FROM query_log q
     JOIN topic_query_log t ON t.query_log_id = q.id
    ORDER BY q.id DESC
    LIMIT 10;"
```

## The invocation log — evidence contract

`invocation_log`, under the same switch, records CLI and MCP invocations
`recall` *rejected* before they became a query: parse and validation
failures and MCP dispatch, schema and handler rejections. It is the only
evidence of a rejection; it has no `request_id` and no foreign keys. This
section is its evidence contract, the stable shape downstream tooling reads
(surface parity is in the
[surface reference](../reference/surfaces.md#cli-recall)):

| Column | Type | Contract |
|--------|------|----------|
| `id` | integer, autoincrement | Primary key. Also the read and eviction order key: rows are read newest-last by ascending `id`, and the retention cap evicts oldest-first by ascending `id`. |
| `timestamp` | integer | Unix seconds, stamped by the application at rejection time (same convention as `query_log.timestamp`). |
| `surface` | text | Exactly `cli` or `mcp` — never `rest` or `direct`. |
| `rejection_class` | text | One of the closed five-value set below. |
| `tool_name` | text, nullable | SQL NULL on CLI rows. On MCP rows, the verbatim attempted tool name — including a hallucinated name the caller invented for an unregistered tool. For an unknown tool the name is the only part of the call recorded: `raw_input` is `{}`. |
| `raw_input` | text | CLI: the post-binary argv as a JSON array of strings, with every `--principal` value replaced by `[redacted]` (`--principal`, `[redacted]` and `--principal=[redacted]`); `--principal-env` and the variable name it was given are kept as typed. A rejection that names an unknown command, or an unknown subcommand under a recognized group, keeps argv only up to and including that name: `recall --principal work:U0EXAMPLE01 topik add "Example Person" "likes tea"` is stored as `["--principal","[redacted]","topik"]`. A rejection of a `recall topic` command keeps only recall's own names: the command path, the flag names it defines and `--`, with every other token, a `--principal-env` variable name and every `--state-dir` value included, stored as `[redacted]`; an unknown subcommand under `topic` is stored as `["topic","[redacted]"]`, and `recall topic usage --owner work:U0EXAMPLE01 --bogus` as `["topic","usage","--owner","[redacted]","[redacted]"]`. Every other CLI rejection keeps its full argv. MCP: for `mcp_schema` and `mcp_handler`, the verbatim raw tool-call arguments JSON, except for a Topic tool (see `mcp_schema` below); an MCP call with no arguments is stored as the literal `{}` (two bytes, no coercion to `""` or `null`). For `mcp_dispatch` (an unknown tool) it is always `{}`, whatever arguments the call carried: a call of `recall_topic_ad` with an argument object is stored as `{}`. No declared caller value is stored on either surface: the MCP header is never recorded. |
| `error_text` | text | The exact caller-facing rejection text. CLI: the message after the `recall: ` prefix. MCP: the tool-error `TextContent`, or — for a dispatch rejection — the JSON-RPC error message. One exception: when a CLI rejection names an unknown command or subcommand and cobra reported a flag error, the stored text is the fixed form `unknown command "<name>" for "<command path>"`, so nothing typed after the name is stored; stderr still shows the flag error. |

**The closed five-class set.** `rejection_class` is one of exactly these
five, stamped as a constant at the hook site that turned the invocation away;
no sixth value exists and no class is ever derived from error prose:

- `cli_parse`: a CLI parse rejection (flags/positional args) before the
  subcommand body ran.
- `cli_validation`: a CLI validation rejection inside the subcommand body,
  before any core call.
- `mcp_dispatch`: an unknown or hallucinated tool name, rejected at the MCP
  receiving middleware before any handler was selected. The row keeps the
  name and `{}`, never the arguments.
- `mcp_schema`: a known tool whose arguments failed schema validation. For
  `recall_topic_usage` the row keeps the argument object's property names
  with every value stored as `[redacted]` (the placeholder alone when the
  arguments are not an object), so `{"owner":"work:U0EXAMPLE01","bogus":1}`
  is stored as `{"owner":"[redacted]","bogus":"[redacted]"}`.
- `mcp_handler`: a handler-level validation rejection, after schema
  validation but before the core call.

The [caller refusals](../reference/connector-deployments.md#caller-refusals)
(`visibility config missing`, `caller identity missing`,
`caller not recognized`) and config-problem refusals of a connector
deployment are not rejections: they write no `invocation_log` row. The Topic
refusals (`accepted caller identity required`, `admin caller required`, the
owner texts and `database unavailable`) are not rejections either, and only a
Topic tier-1 rejection (a CLI parse failure or an MCP schema failure) writes
a row; no `mcp_handler` row is written for a Topic tool. Both caller-flag
rejections (both flags given, or a flag on `recall serve`, `recall supervise`
or `recall secrets`) are `cli_validation` rows.

**A CLI row goes to the invocation's state directory.** When argv carries
`--state-dir`, a CLI rejection's row is written only in the directory it
names, wherever the flag sits and even when the rejection (an unknown
command, an unknown flag) came before the flag was parsed;
`RECALL_STATE_DIR` and the default never apply. Only an invocation without
`--state-dir` records its row in the directory `RECALL_STATE_DIR` or the
default resolves. A `--state-dir` with an empty, whitespace-only or missing
value writes no row anywhere. A `--state-dir` typed after an unknown command
name still picks the directory, although the row's `raw_input` stops at the
name.

**The install step writes no row.** Rejections of the hidden
[`recall install visibility-config`](../reference/operator-commands.md#recall-install-visibility-config-cli-only-install-step)
(and of its `recall install` group) are classified `cli_parse` or
`cli_validation` like any other, but are never recorded: writing a row opens
the state directory's database, creating and migrating it when absent, and
`make install` runs this step before any database may exist.

**Four pre-dispatch MCP cases produce no row.** A malformed JSON-RPC frame, a
call to an unknown JSON-RPC method (a method name the server does not
implement, such as `no/such/method`; the well-known methods `initialize`,
`tools/list`, and `tools/call` are all served normally), a `tools/call` whose
params fail to unmarshal (the SDK screens the request shape before the
receiving middleware, and the stdio bridge rejects it locally without
forwarding), and a request over the MCP request size limit (refused by serve,
or by the stdio bridge before forwarding; see [MCP tools](../reference/mcp.md))
are turned away before the dispatch hook observes them, so none writes an
`invocation_log` row.

**Absence is ambiguous.** No row can mean logging was `off`, the write
failed, a pre-dispatch MCP case, the install step, or a CLI rejection with
an empty, whitespace-only or missing `--state-dir` value. A missing row is no proof an
invocation was accepted.

**JSON-RPC code and data are not stored.** For an MCP dispatch rejection only
the `error_text` (the JSON-RPC error message) is persisted; the numeric error
code and any structured `data` are not. The wire stability of the code and
data is covered by the MCP wire tests, not by this log.

## The invocation log — operator knobs

**Gate.** [`RECALL_QUERY_LOG`](#the-switch) `off` withholds these rows too;
there is no separate knob.

**Privacy implication.** Apart from the redactions in the `raw_input` row
above, rows store the caller's argv or tool arguments, which may carry query
text or filter values, in cleartext, even though the invocation was turned
away.

**Retention cap (`RECALL_INVOCATION_LOG_CAP`).** Oldest rows are evicted
once a write would exceed the cap: default `10000`, kept when unset or
empty, overridden by a positive decimal integer; there is no CLI flag. A
malformed value (non-integer, zero or negative) is handled per surface:

| Surface | Malformed `RECALL_INVOCATION_LOG_CAP` |
|---------|----------------------------------------|
| `recall serve` | Refuses to start and exits non-zero, even when logging is `off` — a misconfigured retention knob must not fall through to the default. |
| `recall` one-shot CLI rejection path | Skips the invocation-log write silently. The command's output and exit code are byte-identical to a run with the write disabled; the bad cap never disturbs the rejection already being reported. |

**Non-fatality.** A failed invocation-log write never changes a command's
outcome. In a read-only CLI state directory, a dropped row writes one stderr
diagnostic (`recall invocation-log: insert failed for surface cli class
<class>: state directory is read-only`). Other one-shot CLI invocation-log
write failures write **zero** bytes to any stream. Served MCP failures can
write one diagnostic to serve's stderr; the tool response is unchanged.
Logging off remains silent.

Read it as in [Inspecting the log](#inspecting-the-log); the 20 most recent
rejections:

```
sqlite3 "$RECALL_STATE_DIR/recall.db" \
  "SELECT datetime(timestamp,'unixepoch') AS ts, surface, rejection_class, error_text
     FROM invocation_log
     ORDER BY id DESC
     LIMIT 20;"
```
