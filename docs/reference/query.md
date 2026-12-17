# Query and annotate

Message reads and annotations: [`recall query`](#recall-query) and
[`recall_query`](#recall_query), [`recall annotate`](#recall-annotate) and
[`recall_annotate`](#recall_annotate). What a query returns is in
[Query results](query-results.md); paging is the
[Shared pagination contract](pagination.md).

## `recall query`

```
recall query [text] [--mode <mode>] [filter flags] [--half-life-days <n>]
             [--intent <question>] [--k <n>] [--max-total <n>]
             [--cursor <token>] [--json] [--state-dir <path>]
```

Browse or search items. With no text (and no `--mode`) it browses, newest
first; with text it defaults to semantic mode. In a
[connector deployment](connector-deployments.md) a query first passes
[the access gate](connector-deployments.md#the-access-gate), and an accepted
caller sees only its visible conversations
([Read scoping](connector-deployments.md#read-scoping)): a filter naming an
invisible conversation returns the same empty page as a nonexistent one, and
`has_more`, `more_beyond_budget` and `total_matching` count visible results
only. In disabled mode every query writes the
[disabled-mode warning](connector-deployments.md#disabled-mode) on stderr.

Fresh and cursor queries support read-only CLI state access under the
[state-directory prerequisites](../operator/setup.md#1-state-directory).

**No text = browse = newest-first, at most `k` per page.** Browse does not rank,
so on-topic evidence older than the page is absent from it; its
[`total_matching`](pagination.md#browse-total_matching) shows the population size.
Add query text to rank over the full history: ranked modes are
filter-first, so `--author` and every other filter narrow the candidates
*before* ranking (with one `--after`/`--before` exception for chunk envelopes,
see [Filters on chunk envelopes](#filters-on-chunk-envelopes)), and ranking
spans that population's entire history with no recency window (recency decay
is opt-in with `--half-life-days`).

`--author` matches an exact author ID; use it when you hold that ID.
`--poster` takes a poster ID or any name the poster has had (matched exactly)
and reports the posters it matched in `matched_posters`; an empty
`matched_posters` means no poster record matched, so use `--author` instead
(see [Poster filter](#poster-filter)).

When semantic search is off, every mode but browse and lexical is refused, so use lexical or browse.
The semantic/hybrid advice below applies when semantic search is on.

Match the mode to the question:

- **Exact tokens or identifiers** (error codes, literal strings): `--mode lexical`
  with the token alone. Extra words dilute the match, and hybrid's semantic leg
  buries the literal hit under near-topic items.
- **Enumeration** ("every mention of X"): `--mode lexical` with the term itself
  and no scope filter the question didn't name, because filters exclude
  silently.
- **Topical or persona questions** ("what does X talk about"): query text with
  `--mode hybrid`, whose lexical leg catches must-match terms while the
  semantic leg catches paraphrase.
- **"Most recent N"**: bare browse. Ranked order is relevance, not recency.

### Positional argument

| Argument | Notes |
|----------|-------|
| `[text]` | Optional. Empty or whitespace-only is browse. Mutually exclusive with `--cursor`. |

### Retrieval mode

| Flag | Values | Default |
|------|--------|---------|
| `--mode` | `browse`, `lexical`, `semantic`, `hybrid` | `semantic` when text is present; `browse` when text is absent |

Mode is ignored when `text` is empty.

- **browse:** items newest-first by timestamp; no model call.
- **lexical:** FTS5 / BM25 ranked over the filtered population.
- **semantic:** KNN over the embedding index (requires the TEI sidecar).
- **hybrid:** reciprocal-rank fusion of the semantic and lexical legs.

Items not yet embedded are absent from the semantic leg until embedded;
`hybrid` can still return them through its lexical leg.

**With semantic search off.** Browse and lexical remain available in every
deployment with a healthy database and no upgrade. Semantic, hybrid and text
without a mode (still semantic) are refused with the
[off reason](../operator/availability.md#reason-strings); no mode silently
becomes lexical. The rule covers fresh requests and valid continuations,
including semantic or hybrid cursors started before off. Caller checks,
request validation, cursor decoding and effective-mode resolution precede
the off refusal; an upgrade or database failure takes precedence over it
([Failure matrix](../operator/availability.md#failure-matrix)). Browse and
lexical keep their existing result shapes, ranking and filters.

**With semantic search on and the embedder down.** A connector deployment
whose database is available and which is not upgrading keeps serving
`browse` and `lexical`, and refuses `semantic` and `hybrid` (and text with no
mode, which is semantic)
with `embedding backend unavailable`. `hybrid` is never downgraded to
`lexical`. Open mode refuses every mode. Cursor chains follow the same split
([Cursors while the embedder is down](pagination.md#cursors-while-the-embedder-is-down)),
and status lists the served modes ([`recall status`](status.md#recall-status)).
The full rule is in
[Connector deployments: degraded query modes](../operator/availability.md#connector-deployments-degraded-query-modes).

### Filter flags

All filter flags are conjunctive (AND) and mutually exclusive with `--cursor`.

| Flag | Notes |
|------|-------|
| `--source <s>` | Items from one connector instance: an instance name, never a kind. |
| `--scope <s>` | Items in this scope (e.g. a Slack channel ID). |
| `--after <RFC3339>` | Items at or after this timestamp (inclusive). |
| `--before <RFC3339>` | Items at or before this timestamp (inclusive). |
| `--author <s>` | Items from this author. |
| `--poster <id-or-name>` | Messages by every poster the value matches. See [Poster filter](#poster-filter). |
| `--filter <key>[=<value>]` | Metadata-or-annotation predicate. **Repeatable.** |

`--filter` grammar, evaluated through one filter path over ingest-time
metadata and caller-attached annotations alike:

- `--filter urgent`: bare key; the key is present with any value.
- `--filter urgent=high`: strict equality (the one exception is the
  `mentions` key, below).
- `--filter urgent=`: strict empty-string equality.

#### Connector metadata keys

Items stored by a connector instance carry these source-neutral metadata keys,
written once when the item is stored. This is the canonical list; the MCP
`filters` parameter matches the same keys.

| Key | Meaning |
|-----|---------|
| `conversation_name` | The conversation's name when the item was stored. Absent when unknown. |
| `conversation_kind` | `public_channel`, `private_channel`, `dm` or `group_dm`. Present on every connector item. |
| `thread_key` | The native message ID of the thread's root (a root carries its own ID). Absent when the message is neither a reply nor a root. |
| `mentions` | The poster IDs the message mentions, such as `work:U0EXAMPLE01`. Absent when it mentions nobody. |
| `author_name` | The author's name when the item was stored, trimmed and NFC-normalized. Absent when the connector gave none. |

- `--filter mentions=work:U0EXAMPLE01` matches when any mentioned poster ID
  equals the value. `mentions` is the only key matched element by element; a
  list under any other key matches only its formatted form.
- An absent value is omitted, never written empty, so `--filter thread_key`
  selects threaded connector messages and `--filter conversation_kind` selects
  connector items (plus any item annotated with a key of the same name).
- Legacy Slack items (source `slack`), which an older database may hold, keep
  their old metadata (`channel`, `author_user_id`, `permalink`, `subtype`,
  `thread_ts`) and carry none of these keys.

#### Poster filter

`--poster <id-or-name>` (`poster` on [`recall_query`](#recall_query)) selects
the messages of every poster the value resolves to, resolved once, on the
fresh query:

- **A poster ID selects that poster alone**: a value byte-equal to an existing
  poster ID, even when another poster has a name equal to it.
- **Any other value is a name, matched in exact mode** against every name each
  poster has had, past names included, as an
  [exact-mode](posters.md#exact-mode) lookup compares it after
  [normalization](posters.md#name-matching). Every poster with a matching name
  is selected; nothing is auto-picked.
- **It ANDs with every other filter**, `--author` included.
- **Only poster authors match**: an item whose author is not a poster ID, such
  as a legacy Slack item, never matches.
- **An empty value is a validation error.** A value empty after normalization
  (`""`, whitespace only, a lone `@`) is rejected before anything is read:

  ```
  recall: --poster: must not be empty after normalization
  recall_query: poster: must not be empty after normalization
  ```

**`matched_posters`.** Every page of a query that uses the filter carries a
page-level `matched_posters` list:

| Field | Type | Notes |
|-------|------|-------|
| `poster_id` | string | The poster ID, `<instance>:<native-id>`. |
| `matched_name` | string or `null` | The recorded name the value matched; it can be a past name. `null` when the value matched the poster ID. |
| `current_name` | string or `null` | The poster's current name; `null` when unknown. |

- Ordered by poster ID ascending, bytewise, and identical on every page of the
  chain.
- No match is not an error: `matched_posters` is `[]` and the page is empty,
  with exit code 0 on the CLI, including a deployment with no poster records.
- Absent on a query without the filter.
- The same for every caller: it depends only on poster records, which are
  [not private](connector-deployments.md#poster-records-are-not-private). The
  messages returned stay limited to the caller's visible conversations.

When a name matches several posters, pass one `poster_id` from the list to
narrow the query:

```json
{
  "results": [...],
  "has_more": false,
  "more_beyond_budget": false,
  "matched_posters": [
    {"poster_id": "work:U0EXAMPLE01", "matched_name": "Example Name", "current_name": "Example Poster"},
    {"poster_id": "work:U0EXAMPLE02", "matched_name": "Example Name", "current_name": null}
  ]
}
```

(`request_id` elided.)

**Paging.** The filter is a fresh-query parameter (`--poster` / `poster` in
the [cursor-exclusivity](pagination.md#cursor-exclusivity) offender list). The
cursor carries the resolved poster set, as an additive field within the same
cursor wire version, so every page filters by the same posters and repeats
the same `matched_posters` even when names change mid-chain. A name lookup
chain, by contrast,
[can skip or repeat a poster](connector-deployments.md#name-lookup-chains-can-skip-or-repeat-a-poster).

**Human output.** The table prints one `matched posters` line, after the
browse total line and before the pagination trailer, showing how the value
matched each poster (the matched name, or `ID`) and its current name (`-` when
unknown). Without `--poster` it is not printed:

```
--- matched posters: work:U0EXAMPLE01 (matched "Example Name", current "Example Poster"), work:U0EXAMPLE02 (matched "Example Name", current -)
--- matched posters: work:U0EXAMPLE01 (matched ID, current "Example Poster")
--- matched posters: none
```

**Query log.** `query_log.filters_json` records the value as supplied, under
the key `Poster`, not the resolved set (see the
[Query log](../operator/query-log.md)).

#### Filters on chunk envelopes

A chunk envelope groups adjacent messages that can differ in author,
timestamp, metadata and annotations. Filters are checked against each message
on its own:

- A chunk is returned only if at least one message passes **every** active
  filter on its own (`--source`, `--scope`, `--after`, `--before`, `--author`,
  `--poster` and every `--filter` pair). One message by `--author X` plus a
  different message carrying `--filter urgent` does not qualify it.
- `matched_constituents` lists only the passing messages. The others stay in
  `constituents` and can appear in the [text excerpt](query-results.md#text-excerpts)
  as context, whatever their author, time or metadata.
- A chunk whose time span overlaps the window but none of whose messages falls
  inside it is not returned.

On a lexical chunk hit (lexical mode, or hybrid's lexical leg), a passing
message must also be one of the chunk's token-matching messages, unless no
message contains a query token and the
[`matched_constituents` fallback](query-results.md#result-envelope-shape)
makes every message a candidate. So a lexical chunk hit is dropped from the
lexical leg when some messages contain a query token but none of those pass
every filter; in hybrid mode the semantic leg can still return the chunk. A
chunk envelope has no `author` field: read `matched_constituents` to see which
messages satisfied `--author` or `--poster`, and
[`posters`](query-results.md#posters-on-result-envelopes) to see who wrote
them.

Chunks matching directly on their own text or embedding are filtered before
ranking, so with `--author`, `--poster` or a `--filter` pair active the
`--max-total` depth is spent only on chunks that are returned. The exception
is `--after`/`--before` alone: the window then narrows those chunks by their
time span before ranking and checks each message after ranking, so a chunk
straddling a bound can take a depth slot and then be dropped. A query
filtered only by time can therefore return fewer such chunks than the depth
allows. Chunks wholly inside the window, and matches on individual messages,
are unaffected.

### Recency bias

| Flag | Default | Notes |
|------|---------|-------|
| `--half-life-days <n>` | Disabled (0) | Positive finite number; fractions accepted (`0.5` is a 12-hour half-life). |

When set, each ranked result's score is multiplied by
`2^(−age / half_life_days)`, with age measured from the query's frozen
reference time (captured in the cursor at page 1). The rejections and silent
no-ops are in
[half_life_days validation](pagination.md#half_life_days-validation).

recall never applies decay on its own and reads no per-source value. A
starting point is 14 days for an active Slack workspace (a month-old message
weighs a quarter) and 60 days for a quieter one; omit the flag to rank purely
by similarity.

### Intent

| Flag | Default | Notes |
|------|---------|-------|
| `--intent <question>` | Absent | The natural-language question behind the query. |

Diagnostics only: trimmed and stored in `query_log.intent`, with no effect on
ranking, filtering or the page. Empty or whitespace-only is stored as SQL
NULL. It is a fresh-query flag, named in the
[cursor-exclusivity](pagination.md#cursor-exclusivity) offender list beside
`--cursor`. It is optional on the CLI and **required on fresh MCP
`recall_query` calls**, a recorded surface exception (see
[Surface parity](surfaces.md#surface-parity)).

### Pagination

| Flag | Default | Max | Notes |
|------|---------|-----|-------|
| `--k <n>` | `25` | `1000` | At most this many results per page. Non-positive or > 1000 is rejected. |
| `--max-total <n>` | `100` | — | Cumulative result-count cap across the cursor chain. Non-positive is rejected. |
| `--cursor <token>` | — | — | Resume token. Exclusive with every fresh-query flag and positional text. |

Results carry [bounded text excerpts](query-results.md#text-excerpts).
The [query page size limit](pagination.md#query-page-size) can return fewer
than `k` results; follow the cursor while `has_more` is true.
`--json` and the table output are in [Output](query-results.md#output).

## `recall_query`

Search or browse the index. The parameters, semantics and response are
[`recall query`](#recall-query)'s.

**`intent` is required on fresh `recall_query` calls.** A fresh call (no
`cursor`) that omits `intent` or supplies only whitespace is rejected with
`recall_query: intent is required on fresh queries; pass the underlying natural-language question verbatim`,
so an MCP client that passes no `intent` fails every fresh query. Cursor
continuations are unaffected.

| Parameter | Type | Default | CLI form |
|-----------|------|---------|----------|
| `text` | string | (absent = browse) | `[text]` |
| `mode` | enum | `semantic` | `--mode` |
| `source`, `scope`, `author`, `poster` | string | — | `--source`, `--scope`, `--author`, `--poster` |
| `after`, `before` | string (RFC3339) | — | `--after`, `--before` |
| `filters` | array of `{key, value?}` | — | `--filter`: absent `value` is the bare key; a present `value`, `""` included, is strict equality |
| `half_life_days` | number | Disabled | `--half-life-days` |
| `intent` | string | **required on fresh queries** | `--intent`; forbidden with `cursor` |
| `k` | integer | `25` | `--k` |
| `max_total` | integer | `100` | `--max-total` |
| `cursor` | string | — | `--cursor`; accepts only a cursor `recall_query` or `recall query` issued |

The response is the same page as `recall query --json`; on a refused query the
`request_id` rides in the `TextContent`
([Query-refusal request id](query-results.md#query-refusal-request-id)). The
tool description carries the same mode, author-versus-poster and
[size guidance](../skills/recall-search/SKILL.md#step-4-read-the-output) as
`recall query --help`, including how to read a result saved to a file by a
client. It uses parameter names in place of flags.

## `recall annotate`

```
recall annotate [item-id | --source <s> --external-id <e>]
                --tag <t> [--tag <t> ...]
                --set <k>=<v> [--set <k>=<v> ...]
                [--json] [--state-dir <path>]
```

Attach tags and key/value entries to an existing item. At least one `--tag` or
`--set` is required.

| Argument or flag | MCP parameter | Notes |
|------------------|---------------|-------|
| `[item-id]` | `item_id` | Internal item ID (positive integer). Exclusive with the pair below. |
| `--source <s> --external-id <e>` | `source`, `external_id` | Source + external-ID pair; both or neither. |
| `--tag <t>` | `tags` | Bare tag. **Repeatable.** |
| `--set <k>=<v>` | `entries` (`{key, value}`, `value` required, `""` valid) | Key/value entry. **Repeatable.** Split on the first `=`; the value may contain `=`. An empty key is an error. |
| `--json` | — | Emit the `AnnotateResult` as JSON. |

Annotations are additive and idempotent: re-attaching an identical tag or
`(key, value)` pair is a no-op reported in the result, and the same key with
another value accumulates a second row. No surface can remove one. A tag is
filterable at once with `--filter <tagname>`; the index update is synchronous
and needs no GPU.

**Admin only in connector deployments.** Bots are read-only on messages: what a
bot wants to remember belongs in [Topics](topic-overview.md). In a connector
deployment, enforced or disabled, and under a config problem, only
[admin](connector-deployments.md#admin) may annotate, declared with
`--principal-env` as in
[Admin through the CLI](../operator/secrets.md#admin-through-the-cli). Every other
caller (a declared bot or human, no declaration, a wrong admin secret) gets
one fixed refusal on stderr, exit code 1, nothing on stdout and nothing
written:

```
recall: admin caller required
```

It never echoes the declaration, carries no `request_id` line and writes no
`invocation_log` row. Only the command-line parse runs before it, so every
caller sees those errors: a bad item reference (both forms, neither, an
`item-id` that is not a positive integer, `--source` without `--external-id`
or the reverse) and a `--set` with no `=` or an empty key. Admin then passes
[the access gate](connector-deployments.md#the-access-gate) (under a config
problem, admin gets the config-problem text) and may annotate any item. The
remaining checks run after the admin check and the gate, so only admin sees
them: no `--tag` and no `--set`
(`at least one --tag or --set is required`), and an empty or whitespace-only
`--tag`. In open mode every call proceeds and the caller flags are ignored.
Reading is not restricted: every caller that can see an item reads and
filters its annotations.

## `recall_annotate`

The parameters are in the [`recall annotate`](#recall-annotate) table, and the
admin rule is the same: every non-admin caller gets the bare text
`admin caller required` as a tool error (no tool-name prefix, no
`request_id`), byte-identical to the CLI's apart from `recall: `, and nothing
is written. Only two checks run before it, so every caller sees their errors:
[schema validation](mcp.md#argument-validation) of the arguments (an unknown
property, a wrong type, an entry without `value`) and the item reference (both
forms, neither, an `item_id` not greater than 0, `source` without
`external_id` or the reverse). After the admin check and the gate, only admin
sees: no tags and no entries (`at least one tag or entry is required`), an
empty or whitespace-only tag, and an entry with an empty `key`. In open mode
every call proceeds.
