# Conversation membership

The membership reads answer who is in which conversation:
[`recall poster conversations`](#recall-poster-conversations) /
[`recall_poster_conversations`](#recall_poster_conversations) and
[`recall conversation members`](#recall-conversation-members) /
[`recall_conversation_members`](#recall_conversation_members). Each pair runs
one core implementation and returns the same page on both surfaces. Unlike
[poster records](posters.md), conversation membership is protected.

## `recall poster conversations`

```
recall poster conversations <poster-id> [--k <n>] [--max-total <n>]
                            [--json] [--state-dir <path>]
                            [--principal <id> | --principal-env <VAR>]
recall poster conversations --cursor <token> [--json] [--state-dir <path>]
                            [--principal <id> | --principal-env <VAR>]
```

List the conversations where a poster is a current member, within the
conversations the caller can see (admin: all), sorted by conversation
reference ascending (bytewise). Each result is a
[poster conversation entry](#poster-conversation-entry).

| Argument or flag | MCP parameter | Default | Notes |
|------------------|---------------|---------|-------|
| `<poster-id>` | `poster_id` | — | Required without `--cursor`. `<instance>:<native-id>`, for example `work:U0EXAMPLE01`. A malformed ID is rejected; an unknown poster gives an empty page. |
| `--k <n>` | `k` | `25` | Page size, max `1000`. |
| `--max-total <n>` | `max_total` | `100` | Delivery budget across the cursor chain. |
| `--cursor <token>` | `cursor` | — | Resume token from a prior poster-conversations page. Exclusive with `<poster-id>` and every flag above; resumes only a poster-conversations listing. |
| `--json` | — | Off | Emit the page as JSON. CLI rendering only. |
| `--principal <id>`, `--principal-env <VAR>` | — | None | Global flags: the [caller](surfaces.md#caller-declaration) the answer is scoped to. |

The table has one row per conversation: `CONVERSATION`, `CURRENT NAME` (`-`
when unknown), `KIND`, `FIRST SEEN` and `LAST SEEN` (RFC 3339, UTC), then the
pagination trailer of [`recall poster list`](posters.md#recall-poster-list):

```
CONVERSATION      CURRENT NAME     KIND             FIRST SEEN            LAST SEEN
work:C0EXAMPLE01  example-channel  public_channel   2026-10-01T09:00:00Z  2026-10-05T11:58:00Z
work:C0EXAMPLE02  example-private  private_channel  2026-10-03T09:30:00Z  2026-10-05T11:58:00Z

--- (no more results)
```

## `recall conversation members`

```
recall conversation members <conversation-ref> [--humans-only] [--k <n>] [--max-total <n>]
                            [--json] [--state-dir <path>]
                            [--principal <id> | --principal-env <VAR>]
recall conversation members --cursor <token> [--json] [--state-dir <path>]
                            [--principal <id> | --principal-env <VAR>]
```

List the current members of a conversation the caller can see (admin: any),
sorted by poster ID ascending (bytewise). A conversation the caller cannot see
gives the same empty page as one that does not exist. Each result is a
[conversation member entry](#conversation-member-entry).

The arguments and flags are `recall poster conversations`', with
`<conversation-ref>` (MCP `conversation`) in place of `<poster-id>`:
`<instance>:<native-conversation-id>`, for example `work:C0EXAMPLE01`, required
without `--cursor`; a malformed reference is rejected. The cursor resumes only
a conversation-members listing.

`--humans-only` (MCP `humans_only`, boolean, default `false`) lists only
members whose bot flag is known to be false. Bots and unknown bot flags are
excluded; gone human members remain listed. Filtered JSON entries omit
`is_bot`; the table keeps its `BOT` column with `false` values. Omitted or
explicitly false leaves the output unfiltered.

The filter applies before paging: `k`, the delivery budget, `has_more` and
`more_beyond_budget` count only matching members. The cursor keeps the filter;
passing `--humans-only` / `humans_only` beside it is rejected, even as `false`.

For example, `recall conversation members work:C0EXAMPLE01 --humans-only --json`
and `recall_conversation_members` with
`{"conversation":"work:C0EXAMPLE01","humans_only":true}` return the same page.

The table has one row per member: `ID`, `CURRENT NAME` (`-` when unknown),
`BOT` and `GONE` (`true`, `false` or `unknown`), as in the poster list, then
the same trailer:

```
ID                CURRENT NAME    BOT      GONE
work:U0EXAMPLE01  Example Bot     true     false
work:U0EXAMPLE02  Example Poster  false    unknown
work:U0EXAMPLE03  -               unknown  unknown

--- (no more results)
```

## MCP tools

[`recall_poster_conversations`](#recall_poster_conversations) and
[`recall_conversation_members`](#recall_conversation_members) take the
parameters in the tables above, one to one. The caller is declared in the
`X-Recall-Principal` header, never a parameter. Each returns the page in
`structuredContent` and as the text of one `TextContent`, byte-identical to the
command's `--json` output without its final newline. The tool descriptions
state what the commands' `--help` does: the entry fields, the sort order, that
a malformed ID is an error, the empty-page rules, the page shape with the `k`
and `max_total` defaults, the cursor rules and that membership is protected.

### `recall_poster_conversations`

The [`recall poster conversations`](#recall-poster-conversations) parameters.

### `recall_conversation_members`

The [`recall conversation members`](#recall-conversation-members) parameters.

## Membership filtering

- **The caller's visible conversations.** A membership read answers only within
  the conversations the caller can see for messages
  ([Read scoping](connector-deployments.md#read-scoping)). Admin, and every
  caller in disabled or open mode, sees every conversation.
- **A poster's conversations** are its current memberships in conversations the
  caller can see; asked about another poster, an accepted caller gets only those
  within its own visible set. An unknown poster ID gives the same empty page as
  a poster whose conversations are all invisible.
- **A conversation's members** are listed in full by default when the caller
  can see the conversation, or restricted to known non-bots with `humans_only`.
  One it cannot see and one that does not exist give byte-identical empty pages.
- **Current membership only.** Entries come from the latest membership report
  recall applied: a poster that has left is not listed, and a join appears on
  the next read. Names, kinds and flags are as recall has them now.
- **Caller refusals apply.** In a connector deployment the membership reads pass
  [the access gate](connector-deployments.md#the-access-gate) and get its
  [caller refusals](connector-deployments.md#caller-refusals) with enforcement
  on; under a config problem every caller, admin included, gets the
  config-problem text. Without connectors and in disabled mode they are never
  refused for who is asking.
- **Malformed input is rejected**, never answered with an empty page.
- **Cursors carry no visibility.** Each page is answered for the caller
  presenting the cursor ([Cursor binding](pagination.md#cursor-binding)).

## Poster conversation entry

| Field | Type | Notes |
|-------|------|-------|
| `conversation` | string | The conversation reference, `<instance>:<native-conversation-id>`. |
| `current_name` | string or `null` | The conversation's current name; `null` when unknown. |
| `kind` | string | `public_channel`, `private_channel`, `dm` or `group_dm`. |
| `first_seen`, `last_seen` | string (RFC 3339, UTC) | When recall first and last observed the membership. |

```json
{
  "results": [
    {
      "conversation": "work:C0EXAMPLE01",
      "current_name": "example-channel",
      "kind": "public_channel",
      "first_seen": "2026-10-01T09:00:00Z",
      "last_seen": "2026-10-05T11:58:00Z"
    },
    {
      "conversation": "work:C0EXAMPLE02",
      "current_name": "example-private",
      "kind": "private_channel",
      "first_seen": "2026-10-03T09:30:00Z",
      "last_seen": "2026-10-05T11:58:00Z"
    }
  ],
  "has_more": false,
  "more_beyond_budget": false
}
```

## Conversation member entry

| Field | Type | Notes |
|-------|------|-------|
| `poster_id` | string | The member's poster ID, `<instance>:<native-id>`. |
| `current_name` | string or `null` | The poster's current name; `null` when unknown. |
| `is_bot` | boolean or `null` | The bot flag; `null` when unknown. Omitted only on humans-only pages. |
| `gone` | boolean or `null` | Whether the poster is known to be gone; `null` when unknown. Always present. |

A member's full record is one [`recall poster get`](posters.md#recall-poster-get)
away.

```json
{
  "results": [
    {
      "poster_id": "work:U0EXAMPLE01",
      "current_name": "Example Bot",
      "is_bot": true,
      "gone": false
    },
    {
      "poster_id": "work:U0EXAMPLE02",
      "current_name": "Example Poster",
      "is_bot": false,
      "gone": null
    }
  ],
  "has_more": false,
  "more_beyond_budget": false
}
```

Both pages follow the [Shared pagination contract](pagination.md), one entry
per result; `results` is `[]` on an empty page, and neither carries
`total_matching` or `request_id`.

## Membership availability and logging

- **Independent of path health.** Embedder, chunker, connector
  and upgrade state do not affect the membership reads; they keep answering
  through an upgrade. The access gate refuses unauthorized callers; under a
  config problem it refuses every caller, and `recall serve` does not start.
- **Read-only CLI state access** requires the
  [state-directory prerequisites](../operator/setup.md#1-state-directory).
- **No query log.** No `query_log` rows and no `request_id`. Rejections are
  recorded in `invocation_log` under the classes below; a caller refusal writes
  no row.
- **The stdio bridge** lists and forwards the membership tools like every other.

## Membership errors

On the CLI the text follows `recall: ` on stderr and the exit code is 1; on MCP
it is a tool error. The rows show `recall poster conversations` /
`recall_poster_conversations`; for `recall conversation members` /
`recall_conversation_members` the texts are the same with
`<conversation-ref>` / `conversation` and that tool's name, except where a row
says otherwise.

| Case | CLI | MCP | `invocation_log` |
|------|-----|-----|------------------|
| No positional and no cursor | `recall: <poster-id>: required on a fresh request` | `recall_poster_conversations: poster_id: required on a fresh request` | `cli_validation` / `mcp_handler` |
| Malformed poster ID | `recall: <poster-id>: malformed poster ID "bad": missing ':' between instance and native ID` | `recall_poster_conversations: poster_id: malformed poster ID "bad": missing ':' between instance and native ID` | `cli_validation` / `mcp_handler` |
| Malformed conversation reference | `recall: <conversation-ref>: malformed conversation reference "bad": missing ':' between instance and native ID` | `recall_conversation_members: conversation: malformed conversation reference "bad": missing ':' between instance and native ID` | `cli_validation` / `mcp_handler` |
| Cursor with fresh parameters | `recall: --cursor is exclusive with fresh-query parameters; remove: <poster-id>, --k, --max-total` | `recall_poster_conversations: cursor is exclusive with fresh-query parameters; remove: poster_id, k, max_total` | `cli_validation` / `mcp_handler` |
| `k` below 1 or above 1000, `max_total` below 1 | The [poster list](posters.md#poster-errors) texts | The poster list texts after this tool's name | `cli_validation` / `mcp_handler` |
| Cursor another operation issued | `recall: --cursor: issued by a different operation; re-issue the query from page 1` | `recall_poster_conversations: cursor: issued by a different operation; re-issue the query from page 1` | Not a rejection; no row |
| Caller refusal | `recall: caller identity missing`, or another [caller refusal](connector-deployments.md#caller-refusals) | The same text, bare, with no tool-name prefix | Not a rejection; no row |
| Unknown flag or parameter, wrong value type, extra argument | The flag parser's error | `<tool>: invalid arguments: …` | `cli_parse` / `mcp_schema` |

- Offenders are named in the order positional, `k`, `max_total`, then
  `humans_only` for conversation members (CLI spelling on the CLI).
  `--json`, `--state-dir` and the caller flags never are.
- An empty positional (`""`) is malformed, not missing.
- A malformed request is rejected before the caller is checked, so an
  undeclared caller sending a malformed ID gets the validation error.
- A cursor that cannot be decoded at all gets the other
  [malformed-cursor](pagination.md#malformed-or-version-mismatched-cursor)
  texts in the same `--cursor: …` / `<tool>: cursor: …` form.
