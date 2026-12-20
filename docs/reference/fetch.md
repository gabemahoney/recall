# Fetch full message text

When a query result has `text_truncated: true` and you need the omitted
evidence, use `recall fetch` / `recall_fetch`. Pass the `item_id` values from
`constituents`, or from `matched_constituents` for only the matching messages.
[Query pagination](pagination.md) returns further results; fetch reads the
stored messages behind a result.

## Command and tool

```
recall fetch <item-id>... [--json] [--state-dir <path>]
             [--principal <id> | --principal-env <VAR>]
recall fetch --cursor <token> [--json] [--state-dir <path>]
             [--principal <id> | --principal-env <VAR>]
```

For example, using IDs from a result:

```sh
recall fetch 41 42 --json --principal work:U0EXAMPLE01
recall fetch --cursor "$FETCH_CURSOR" --json --principal work:U0EXAMPLE01
```

`FETCH_CURSOR` is the previous response's `cursor`. On MCP, call
`recall_fetch` with `{"ids":[41,42]}`, then with `{"cursor":"<token>"}`.
The caller declaration travels outside tool arguments, in the HTTP request
header or the bridge's flags; see [Caller declaration](surfaces.md#caller-declaration).
Use `--principal-env` for an admin secret.

| Input | CLI | MCP |
|-------|-----|-----|
| Fresh IDs | Positional `<item-id>...` | `ids`: array of integers |
| Continuation | `--cursor <token>` | `cursor`: string |
| Presentation | `--json` for JSON; otherwise readable text | JSON text and `structuredContent` |
| Environment | `--state-dir` (or `RECALL_STATE_DIR`), `--principal` / `--principal-env` | Declaration outside arguments; state belongs to serve |

IDs are positive signed 64-bit integers, at most 9223372036854775807.
Supply 1 to 1,000 IDs, counted **before** deduplication. Duplicates keep only
their first occurrence. Split a chunk with more than 1,000 constituents into
separate fresh calls of at most 1,000 IDs each, completing each chain.

A nonempty cursor is exclusive with IDs. An empty cursor means a fresh call;
MCP `ids: []` still counts as supplied. A continuation may change presentation
or environment flags. Fetch accepts no query text, filters, `mode`, `k`,
`max_total`, `half_life_days` or `intent`.

## Response

CLI `--json` and MCP's single `TextContent` contain identical two-space
indented JSON, including its trailing newline. MCP's `structuredContent`
carries the same response.

| Field | Meaning |
|-------|---------|
| `messages` | Array of whole Message Records or Pieces. |
| `not_found` | Array of IDs with no currently visible message. |
| `changed` | Array of visible IDs whose partially delivered text changed; fetch them again in a fresh call. |
| `has_more` | Whether to continue with the returned cursor. |
| `cursor` | Present only when `has_more` is true. |

All three categories are always arrays, `[]` when empty. Each preserves the
first-occurrence request order. The chain answers distinct IDs in that order,
finishing one message before starting the next. There are no `results`,
`more_beyond_budget`, `total_matching` or `request_id` fields.

A Message Record has these fields, in this order:

| Field | Meaning / omission |
|-------|--------------------|
| `item_id` | Requested integer ID. |
| `source_ref` | Current reference; omitted when absent. |
| `source` | Current source. |
| `scope` | Current conversation scope; omitted when absent. |
| `conversation_name` | Name stored at ingest; omitted when unknown. |
| `conversation_kind` | Kind stored at ingest: `public_channel`, `private_channel`, `dm` or `group_dm`; omitted when not stored. |
| `author` | Current author; omitted when absent. |
| `timestamp` | RFC 3339 UTC timestamp. |
| `text` | Full stored message text, or the Piece's text; may be empty for a whole message. |
| `text_offset` | Piece only: code-point offset, including zero. |
| `text_full_length` | Piece only: full text's code-point length. |

Text and other fields are current at each call, including a moved message's
scope. Conversation name and kind are the message's stored ingest snapshot,
unchanged by later conversation renames or kind changes. Whole records and
every Piece carry the same fields. Records carry no `metadata_json`,
annotations, `external_id`, Topic summary or `posters`.

Without `--json`, each message has this header, followed by its text verbatim
and one newline; absent header fields appear as `-`:

```
--- item <item_id>  <timestamp>  <source>  <scope>  <author>  <source_ref>
```

A Piece adds `  piece <text_offset>..<end> of <text_full_length>`, where
`end` is offset plus this Piece's code-point length. Nonempty categories
follow the message blocks as `--- not found: <ids>` and
`--- changed: <ids> (fetch again without --cursor)`, with comma-separated IDs
and no spaces. The final trailer is
`--- more results available; resume with --cursor <token>` or
`--- (no more results)`.

## Pieces and continuation

A whole record omits both Piece fields. A split message keeps both fields
on every Piece, including offset zero and the final suffix. Join consecutive
Piece texts by offset without adding separators: they reconstruct the exact
stored text. Offsets, lengths and cuts count Unicode code points, not bytes.

Present each response's cursor until `has_more` is false and `cursor` is
absent. A fetch cursor works on either surface, resumes only fetch, and
carries no caller identity or visibility. Every call checks its current
presenter; holding a cursor grants no access.

Never-existent, deleted and invisible IDs are indistinguishable, including
the continuation bytes. A partly delivered message that becomes hidden or
deleted ends in `not_found`. If it stays visible but its text differs from
the delivered version, it ends in `changed`; no new-version Piece is returned
in that chain. Earlier Pieces then form only a prefix. Start a fresh fetch
for that ID and keep the versions separate. Metadata-only changes do not
interrupt text delivery; an edit restoring the exact text also permits it
to continue.

## Response bound

Responses are bounded by 20,000 rendered Unicode code points using
[Query page size's counting rule](pagination.md#query-page-size): indentation,
JSON escaping, cursor and final newline included; the MCP structured duplicate
is not counted again. The readable CLI form uses the same response.

Text arrives whole when it fits, otherwise in the longest nonempty Piece
that fits. Metadata is never clipped. To guarantee progress, a response with
no answer yet always takes its first answer: an empty whole record or a
terminal `not_found` / `changed` ID advances even if oversized; nonempty text
delivers one code point if no nonempty Piece fits. That one-code-point Piece
may exceed the bound even when metadata alone fits. Query's empty-text
fallback does not apply to fetch.

An all-not-found request finishes in one response whenever the complete final
response fits; otherwise it pages within this rule.

## Errors

Checks run in order: parse/schema, cursor exclusivity, presence, supplied
count, then ID range. The first failing ID is reported. CLI errors write
stderr and exit 1; MCP errors are tool errors (`isError`), not protocol errors.
The final column names the `invocation_log` class when logging is enabled.

| Case | CLI text | MCP text | Invocation class |
|------|----------|----------|------------------|
| Not an integer (including CLI overflow) | `recall: <item-id>: not an integer: "<arg>"` | `recall_fetch: invalid arguments: …` | `cli_parse` / `mcp_schema` (argument-decode failures: `mcp_handler`) |
| Nonempty cursor with IDs | `recall: --cursor is exclusive with fresh-query parameters; remove: <item-id>` | `recall_fetch: cursor is exclusive with fresh-query parameters; remove: ids` | `cli_validation` / `mcp_handler` |
| No IDs and no cursor | `recall: <item-id>: required on a fresh request` | `recall_fetch: ids: required on a fresh request` | `cli_validation` / `mcp_handler` |
| Empty or overlong list (CLI empty uses the preceding row) | `recall: <item-id>: must list 1 to 1000 IDs (got <n>)` | `recall_fetch: ids: must list 1 to 1000 IDs (got <n>)` | `cli_validation` / `mcp_handler` |
| ID below 1 | `recall: <item-id>: must be >= 1 (got <n>)` | `recall_fetch: ids: must be >= 1 (got <n>)` | `cli_validation` / `mcp_handler` |
| Cursor decode / operation / payload failure | `recall: --cursor: <reason>; re-issue the query from page 1` | `recall_fetch: cursor: <reason>; re-issue the query from page 1` | No row |
| [Caller refusal](connector-deployments.md#caller-refusals) | `recall: <text>` | `<text>` | No row |
| Unknown flag/property or misplaced argument | Flag-parser text | `recall_fetch: invalid arguments: …` | `cli_parse` / `mcp_schema` |

A negative CLI ID needs `--` to reach range validation, for example
`recall fetch -- -1`; otherwise the flag parser rejects it. Cursor reasons
are in [Malformed cursor](pagination.md#malformed-or-version-mismatched-cursor).
The shared suffix `re-issue the query from page 1` is retained for fetch:
retry as a fresh fetch. Fixed caller refusals have no MCP tool-name prefix.

## Availability and logging

Gate-passing fresh and continued calls do not consult model-service, connector
or upgrade availability. CLI fetch still requires writable state
([State directory](../operator/setup.md#1-state-directory)). A failed database
open/read returns an error and no response.

Fetch never writes `query_log` or returns a `request_id`, successful or
refused. Only the argument/validation classes above write `invocation_log`;
caller refusals and cursor decode failures do not. Capture follows the shared
[evidence contract](../operator/query-log.md#the-invocation-log--evidence-contract),
including its logging switch and caller-value redaction.
