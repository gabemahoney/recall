# Shared pagination contract

These rules hold on both surfaces for every paginated operation:
[queries](query.md#recall-query), [fetch](fetch.md), the
[poster list](posters.md#recall-poster-list) and
[poster lookup](posters.md#recall-poster-lookup), the
[membership reads](membership.md) and the
[Topic reads](topic-reads.md) (`get`, `list`, `owners`, `search`). "The
operation" below is the one that issued the page.
[Query page size](#query-page-size), [Browse total_matching](#browse-total_matching),
[half_life_days validation](#half_life_days-validation) and
[Chunk-vs-constituent deduplication](#chunk-vs-constituent-deduplication)
apply to queries only. Fetch shares Cursor, Cursor exclusivity, Malformed
cursor, Cursor binding and has-more below. Pagination unit, `k`, `max_total`,
their defaults/budgets and `more_beyond_budget` do not apply to fetch. Its
[response bound](fetch.md#response-bound) uses Query page size's counting rule,
with its own progress exception. What a Topic chain guarantees is in
[Topic pagination](topic-reads.md#topic-pagination).

On MCP, pagination is a `cursor` parameter on the tool itself, not a separate
tool.

## Pagination unit

`k` means **at most k results per page** and `max_total` the most results across
all pages of a cursor chain. One result is:

- **Queries:** one result envelope. A chunk envelope with three constituent
  items counts as **1**, not 3.
- **Poster list and poster lookup:** one poster.
- **Membership reads:** one conversation entry or one member entry.
- **Topic reads:** one Topic for `list`, one value for `get` and `search`,
  one owner for `owners`.

## Defaults and limits

| Parameter | Default | Maximum | Rejection rule |
|-----------|---------|---------|----------------|
| `k` | `25` | `1000` | Non-positive or > 1000 → validation error |
| `max_total` | `100` (`get`, `list` and `owners`: unbounded) | — (caller-controlled) | Non-positive → validation error |

A Topic `get`, `list` or `owners` chain that sets no `max_total` delivers
every result, over a lowered cap and for admin alike. Topic `search` keeps
`100`: a default chain ends at 100 results with `more_beyond_budget: true`
when more matches exist.

`max_total` has no service-imposed maximum. Both surfaces accept any value up
to 9223372036854775807, the largest signed 64-bit integer, fresh or carried in
a cursor, and a chain at that value delivers the whole matching population and
ends with `more_beyond_budget: false`. A larger value is rejected: the CLI
reports the `--max-total` flag value out of range, and MCP returns a
`<tool>: invalid arguments: …` tool error (for example
`recall_query: invalid arguments: …`).

For the Topic reads the same holds for `k` and `max_total`, and the refusal is
a tier 1 error with each surface's own text: on the CLI the flag parse text
`recall: topic list: invalid value for flag --k` (or `--max-total`, with the
command's own name), on MCP the schema text
`recall_topic_list: invalid arguments: k: not a signed 64-bit integer`
(`max_total` likewise), which quotes no value. The range texts of a value that
does parse are tier 5 and the same on both surfaces:
`k: must be >= 1 (got <n>)`, `k: must be <= 1000 (got <n>)` and
`max_total: must be >= 1 (got <n>)`.

No result is silently dropped: a chain ends either with every matching result
delivered or with `more_beyond_budget: true`.

## Query page size

Query pages are capped at 20,000 Unicode code points of rendered JSON: the
CLI `--json` output and MCP `TextContent`, including indentation, JSON
escaping, the cursor and the trailing newline. MCP's `structuredContent`
duplicate carries the same page and is not counted separately. The CLI
table uses the same result page.

A page stops before adding a result that would exceed this cap. That size
stop returns `has_more: true` and `more_beyond_budget: false`; its cursor
continues at the first result not returned. `max_total` still counts results,
and query-log ranks and counts use only the delivered prefix. When candidates
and quota remain, at least one result is always returned, shortening its
[`text`](query-results.md#text-excerpts) further if needed to fit.

The metadata exception is: a page whose required metadata alone exceeds the
cap is returned whole, with result text emptied as needed. Metadata is never
clipped: this includes the complete frozen `matched_posters` list, the cursor
and the delivered result's IDs and references. The exception also covers
zero-result and quota-exhausted empty pages.

## Cursor

The cursor is a stateless, opaque, URL-safe base64 token holding the issuing
operation's normalized parameters and its position in the chain:

| Operation | The cursor carries |
|-----------|--------------------|
| Queries | The normalized query (mode, text, filters, k, max_total, half-life), the resolved poster set of a [poster filter](query.md#poster-filter), the frozen reference time for recency scoring, the keyset position of the last delivered result, and the count delivered so far. |
| Fetch | Pending distinct IDs in request order, the partial head's code-point position and, only while a message is in progress, its full-text digest. No caller identity or visibility. |
| Poster list | `bot`, `source`, `include_gone`, `k`, `max_total`, the last delivered poster ID and the count delivered so far. |
| Poster lookup | The name as given, the exact flag, `k`, `max_total`, the last candidate's score and poster ID, and the count delivered so far. |
| Membership reads | The poster ID or conversation reference, `k`, `max_total`, the last delivered conversation reference or poster ID, and the count delivered so far. |
| Topic reads | The operation's tag (`topic_get`, `topic_list`, `topic_owners` or `topic_search`), the caller it is bound to (see [Cursor binding](#cursor-binding)), `k`, `max_total`, the count delivered so far and the last position: for `get`, the Topic's owner-local number and the last value's position; for `list`, the last folded display key; for `owners`, the last owner identity; for `search`, the scope (every Topic, or the one Topic's owner-local number), the mode, the text, and the last result's score, folded display key and position. Only the caller's own data: never an internal row ID, a value number, a request id or the admin secret. |

The cursor is cross-surface: a cursor from a CLI response resumes the same
operation through its MCP tool, and the reverse. It resumes only the
operation that issued it ([Cursor binding](#cursor-binding)), and survives
service restarts: there is no server-side session.

Query reference times preserve nanoseconds in fixed-width UTC RFC3339
(nine fractional digits), so their length cannot move a page's size boundary.
Earlier cursors with trimmed fractions remain valid under the same wire version.

## Cursor exclusivity

A continuation carries only the cursor. A call that supplies a cursor beside
any fresh parameter of the operation is rejected, naming every offender:

```
--cursor is exclusive with fresh-query parameters; remove: --mode, --k
recall_query: cursor is exclusive with fresh-query parameters; remove: mode, k
```

The fresh parameters, in the order offenders are named, each surface using
its own spelling (the CLI writes a positional as `[text]` or `<name>` and
flags as `--max-total` and so on):

| Operation | Fresh parameters |
|-----------|------------------|
| Queries | `text`, `mode`, `source`, `scope`, `after`, `before`, `author`, `poster`, `filters`, `k`, `max_total`, `half_life_days`, `intent` |
| Fetch | `ids` (CLI positional `<item-id>`) |
| Poster list | `bot`, `source`, `include_gone`, `k`, `max_total` |
| Poster lookup | `name`, `exact`, `k`, `max_total` |
| Membership reads | `poster_id` or `conversation`, `k`, `max_total` |
| Topic `get`, `list`, `owners` | `key` (`get` only), `k`, `max_total`, `owner`, `intent` |
| Topic `search` | `text`, `key`, `mode`, `k`, `max_total`, `owner`, `intent` |

`--json` is presentation, and `--state-dir`, `--principal` and
`--principal-env` are environment: they are allowed beside `--cursor` and are
never offenders.

The Topic reads differ in three ways: a parameter counts as supplied whenever
it is given, an empty value included; exclusivity is the first tier 5 check,
made before the cursor is looked at; and offenders are named by their MCP
name on both surfaces, after `recall: ` on the CLI and bare on MCP:

```
cursor is exclusive with fresh-query parameters; remove: k, max_total
```

Admin continuing its own Topic chain gives no `owner`: the cursor already
names the target.

## Malformed or version-mismatched cursor

A cursor that cannot be decoded, carries a version byte the binary does not
support, or was issued by another operation is rejected, never silently
ignored. The text is `cursor: <reason>; re-issue the query from page 1` after
`<tool>: ` on MCP, and `--cursor: <reason>; re-issue the query from page 1` on
the CLI:

```
recall: --cursor: malformed base64; re-issue the query from page 1
recall_query: cursor: malformed base64; re-issue the query from page 1
```

The reasons are `malformed base64`, `missing version byte`,
`unsupported wire version <n> (want 1)`, `empty payload`,
`unparseable payload` and `issued by a different operation`, plus, for the
poster list, the poster lookup, the membership reads and fetch,
`invalid payload` (a payload no page of that operation could have issued).
None of these rejections is recorded in `invocation_log`.

The Topic reads answer every cursor they cannot use with one text, the same
bytes on both surfaces (after `recall: ` on the CLI, bare on MCP):

```
cursor: not valid for this call; re-issue the call without a cursor
```

Its causes are an empty, malformed or other-version cursor, one another
operation issued (a message cursor included), another bot's cursor, a bot's
cursor presented by admin, and an inconsistent payload, such as a delivered
count past its `max_total` or semantic or hybrid search text over 8,000
bytes. It names none of them, so it says nothing about another bot, and
writes no `invocation_log` row.

## Cursor binding

A cursor is valid only for the operation that issued it. Any other operation
rejects it on either surface, wherever it was issued:

```
recall: --cursor: issued by a different operation; re-issue the query from page 1
recall_poster_list: cursor: issued by a different operation; re-issue the query from page 1
```

A Topic cursor presented elsewhere is refused the same way, and the Topic
reads refuse a message cursor with the Topic text. Every query cursor,
whenever it was issued, resumes on `recall query` and `recall_query`. No
message cursor carries visibility or caller identity: a continued page is
answered for whoever presents the cursor.

A Topic cursor is bound to the caller it was issued to:

- A bot's cursor carries the bot's identity and resumes only for it. Another
  bot presenting it gets the Topic invalid-cursor text.
- Admin's cursor carries an admin marker (a flag, never the admin secret) and,
  on `get`, `list` and `search`, the target admin named; `owners` cursors carry
  no target. Admin continues with the cursor alone. Admin presenting a bot's
  cursor gets the Topic invalid-cursor text, never the missing-owner refusal.
- A bot presenting an admin's cursor gets `admin caller required`, even with
  fresh parameters beside it.

A Topic cursor whose delivered count equals its `max_total` is valid: it
answers an empty final page, with `more_beyond_budget` true exactly when
results remain after its position. A message cursor in that state is refused.
Every page of a Topic chain is read from one snapshot of the database.

## Cursors while the embedder is down

A query cursor resumes in the mode it was issued with. While a
[connector deployment](connector-deployments.md)'s embedder is down
([Retrieval mode](query.md#retrieval-mode)), a `browse` or `lexical` chain
continues normally, including one started before the outage. A `semantic` or
`hybrid` continuation is refused like a fresh query, with its chain's
[refusal request id](query-results.md#query-refusal-request-id), and resumes
once the embedder is back. In open mode every continuation is refused while
the query path is down.

A semantic or hybrid Topic search continuation embeds its frozen query once,
as a fresh call does, and is refused at tier 6 during an embedder outage with
the bare [Topic catalogue text](topic-overview.md#errors). Lexical Topic search chains
are unaffected.

## has-more and final-page cursor

Every page carries a boolean `has_more`. When it is `false` the cursor field
is absent (not present and empty), and the caller should not resume.
`has_more` says only that a next page exists; on browse, how much of the
matching population remains is carried by
[`total_matching`](#browse-total_matching).

## more_beyond_budget

Every page except fetch also carries a boolean `more_beyond_budget`, never
omitted. It is `true` only on the terminal page of a chain that stopped because `max_total`
was exhausted while matching candidates remained: **"you were delivered
`max_total` results; more matching items exist; raise `--max-total` /
`max_total` to retrieve them."** No count is given. It is never `true` beside
`has_more: true`, so it tells a budget-exhausted terminal page from genuine
completion, which are otherwise the same shape:

```json
{"results": [...], "has_more": false, "more_beyond_budget": true}
{"results": [...], "has_more": false, "more_beyond_budget": false}
```

Both surfaces marshal the operation's one page struct verbatim, so the field
is identical on CLI `--json` and MCP. The CLI tables print the trailer
`--- delivery budget (max-total) reached; more matching results exist — raise
--max-total to retrieve them` on such a page, where genuine completion prints
`--- (no more results)`. Ranked query modes emit no remaining or total count.

## Browse total_matching

A browse response (no text, or `mode=browse`, which ignores any text) carries
`total_matching`: the count of items matching the filter, independent of `k`
and `max_total`. A browse page returns at most `k` matches, newest first, so
a reading such as "showing newest 30 of 412" tells the caller that query text,
which ranks over the whole filtered history, would reach evidence beyond
that window.

Ranked modes omit the field: their ranking already spans the filtered
population. An empty population carries `total_matching: 0`. The CLI table
also prints it as the `showing newest N of TOTAL` trailer line.

The count and the page are two separate statements, so an insert between
them can skew `total_matching` against the page by one row. This is not
corrected.

## half_life_days validation

The recency-bias parameter is rejected when it is zero, negative, `NaN`,
`+Inf` or `-Inf`; non-numeric input is caught by the flag parser. Fractional
values are accepted (`0.5` is a 12-hour half-life). It is silently ignored
when `after` or `before` is supplied, or when the query has no text (browse).
Suggested half-lives are in [Recency bias](query.md#recency-bias).

## Chunk-vs-constituent deduplication

A chunk and any of its constituent items are never both in one result set.
Deduplication runs before pagination slicing and holds across the pages of a
chain: a chunk envelope on page 1 suppresses its constituents as singletons
on later pages, and a singleton on page 1 suppresses the chunk that contains
it. The keyset uses the chunk's smallest constituent item ID as its stable
key.
