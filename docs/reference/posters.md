# Poster records

The poster operations read the posters recall has recorded from connector
instances: [`recall poster list`](#recall-poster-list) /
[`recall_poster_list`](#recall_poster_list),
[`recall poster get`](#recall-poster-get) /
[`recall_poster_get`](#recall_poster_get) and
[`recall poster lookup`](#recall-poster-lookup) /
[`recall_poster_lookup`](#recall_poster_lookup). Each pair runs one core
implementation and returns the same struct on both surfaces. Poster records are
[not private](connector-deployments.md#poster-records-are-not-private): there
is no identity parameter, a [caller declaration](surfaces.md#caller-declaration)
is accepted and ignored, and every caller gets the same answer. Who is in which
conversation is protected, and is in [Conversation membership](membership.md).

## `recall poster list`

```
recall poster list [--bot | --bot=false] [--source <instance>] [--include-gone=false]
                   [--k <n>] [--max-total <n>] [--cursor <token>]
                   [--json] [--state-dir <path>]
```

List poster records, sorted by poster ID ascending (bytewise).

| Flag | MCP parameter | Default | Notes |
|------|---------------|---------|-------|
| `--bot` | `bot` | Absent: no bot filter | `--bot` keeps posters flagged as bots; `--bot=false` keeps posters flagged as non-bots. A poster whose flag is unknown matches neither. |
| `--source <name>` | `source` | Absent: no filter | Keeps posters of one connector instance. An instance name, never a kind. Must not be empty. |
| `--include-gone` | `include_gone` | `true` | `--include-gone=false` drops posters known to be gone. |
| `--k <n>` | `k` | `25` | Page size, max `1000`. |
| `--max-total <n>` | `max_total` | `100` | Delivery budget across the cursor chain. |
| `--cursor <token>` | `cursor` | — | Resume token from a prior poster-list page. Exclusive with every flag above; resumes only a poster list. |
| `--json` | — | Off | Emit the page as JSON. CLI rendering only. |

`--bot` and `--include-gone` are boolean flags: a value is given only in the
`=` form (`--bot=false`). `--json`, `--state-dir` and the caller flags are
allowed beside `--cursor`. Filters, ordering and what a chain guarantees are in
[Poster list semantics](#poster-list-semantics).

`--json` emits the page `{results, has_more, more_beyond_budget, cursor?}`,
each result a [poster record](#poster-record); it carries no `total_matching`
and no `request_id`. The table has one row per poster: `ID`, `CURRENT NAME`
(`-` when unknown), `BOT` and `GONE` (`true`, `false` or `unknown`), then the
pagination trailer `recall query` prints, with no `request_id` footer:

| Page | Trailer line |
|------|--------------|
| More results in this chain | `--- more results available; resume with --cursor <token>` |
| Terminal page cut by the budget | `--- delivery budget (max-total) reached; more matching results exist — raise --max-total to retrieve them` |
| Final page | `--- (no more results)` |

```
ID                CURRENT NAME    BOT      GONE
work:U0EXAMPLE01  Example Poster  false    false
work:U0EXAMPLE02  -               unknown  unknown

--- (no more results)
```

## `recall poster get`

```
recall poster get <poster-id> [--json] [--state-dir <path>]
```

Show one poster's [record](#poster-record), including its name history.

| Argument or flag | MCP parameter | Notes |
|------------------|---------------|-------|
| `<poster-id>` | `poster_id` (required) | `<instance>:<native-id>`, for example `work:U0EXAMPLE01`. |
| `--json` | — | Emit the record as JSON. CLI rendering only. |

The text form lists the record's fields, then its name history in first-seen
order, `CURRENT` `yes` on the current name only. A poster with no observed
names prints `(no names observed)` instead of the history table:

```
ID                 work:U0EXAMPLE01
CURRENT NAME       Example Poster
BOT                false
GONE               false
SOURCE IDENTITIES  work:U0EXAMPLE01

NAME            FIRST SEEN            LAST SEEN             CURRENT
Example Name    2026-10-01T09:00:00Z  2026-10-03T09:00:00Z  no
Example Poster  2026-10-03T09:30:00Z  2026-10-05T12:00:00Z  yes
```

An unknown ID exits 1 with a not-found error naming it; a malformed ID is
rejected ([Poster errors](#poster-errors)).

## `recall poster lookup`

```
recall poster lookup <name> [--exact] [--k <n>] [--max-total <n>]
                     [--json] [--state-dir <path>]
recall poster lookup --cursor <token> [--json] [--state-dir <path>]
```

Find posters by name. `<name>` is matched against every name each poster has
been observed using, and every poster scoring at least `0.30` is listed, best
match first, under its best-matching name. Nothing is auto-picked: when several
posters match, all are listed. Scoring is in [Name matching](#name-matching);
the result and chain guarantees in [Poster lookup results](#poster-lookup-results).

| Argument or flag | MCP parameter | Default | Notes |
|------------------|---------------|---------|-------|
| `<name>` | `name` | — | Required without `--cursor`. Passed as typed; case, accents, extra whitespace and one leading `@` are ignored. A name empty after [normalization](#name-matching) is rejected. |
| `--exact` | `exact` | Off | Only posters with a name equal to `<name>` after normalization (score `1`, kind `exact`). See [Exact mode](#exact-mode). |
| `--k <n>` | `k` | `25` | Page size, max `1000`. |
| `--max-total <n>` | `max_total` | `100` | Delivery budget across the cursor chain. |
| `--cursor <token>` | `cursor` | — | Resume token from a prior poster-lookup page. Exclusive with `<name>` and every flag above; resumes only a poster lookup. |
| `--json` | — | Off | Emit the page as JSON. CLI rendering only. |

`--exact` is a boolean flag (`--exact=false`). Each page re-ranks the current
data, so a lookup chain
[may skip or repeat a poster](connector-deployments.md#name-lookup-chains-can-skip-or-repeat-a-poster)
whose names change mid-chain; re-issue a fresh lookup when names may have
changed.

`--json` emits `{results, has_more, more_beyond_budget, cursor?}`, each result
a [lookup candidate](#poster-lookup-results), with no `total_matching` and no
`request_id`. The table has one row per candidate: `ID`, `MATCHED NAME`,
`CURRENT` (`yes` when the matched name is the current one), `CURRENT NAME`
(`-` when unknown), `SCORE` (two decimals; `--json` carries the exact score)
and `KIND`, then the poster-list trailer. For `recall poster lookup mycc`, with
the posters of the [worked example](#worked-example):

```
ID                MATCHED NAME  CURRENT  CURRENT NAME  SCORE  KIND
work:U0EXAMPLE01  Mike          yes      Mike          0.60   phonetic
work:U0EXAMPLE02  Mick          yes      Mick          0.60   phonetic

--- (no more results)
```

## MCP tools

[`recall_poster_list`](#recall_poster_list),
[`recall_poster_get`](#recall_poster_get) and
[`recall_poster_lookup`](#recall_poster_lookup) take the parameters in the
command tables above, one to one, and return the page or record in
`structuredContent` and as the text of one `TextContent`, byte-identical to the
command's `--json` output without its final newline. An unknown `poster_id` is
a not-found tool error. Each tool description states what the command's
`--help` does: for lookup, the normalization, the match kinds best first, the
`0.30` threshold, the order, that nothing is auto-picked, the result fields,
exact mode, the page shape with its defaults, the cursor rules, the
skip-or-repeat caveat and that poster records are not private.

### `recall_poster_list`

The [`recall poster list`](#recall-poster-list) parameters.

### `recall_poster_get`

The [`recall poster get`](#recall-poster-get) parameter, `poster_id`.

### `recall_poster_lookup`

The [`recall poster lookup`](#recall-poster-lookup) parameters.

## Poster record

| Field | Type | Notes |
|-------|------|-------|
| `id` | string | The poster ID, `<instance>:<native-id>`. |
| `current_name` | string or `null` | The poster's current name; `null` when unknown. |
| `names` | array | Every name recall has observed for the poster, in first-seen order. Never `null`; `[]` when none. |
| `names[].name` | string | The name. |
| `names[].first_seen`, `names[].last_seen` | string (RFC 3339, UTC) | When recall first and last observed the name in use. |
| `names[].current` | boolean | `true` on the current name only; `false` on every entry when `current_name` is `null`. |
| `is_bot` | boolean or `null` | The bot flag; `null` when unknown. Always present. |
| `gone` | boolean or `null` | Whether the poster is known to be gone; `null` when unknown. Always present. |
| `source_identities` | array of string | The linked source identities: exactly one entry, its own `id`. |

Name times are observation times, and a name appears only if recall observed
it in use ([Name history limits](connector-deployments.md#name-history-limits)).
The record carries no message-derived data: no conversation or message IDs, no
counts and no text.

```json
{
  "id": "work:U0EXAMPLE01",
  "current_name": "Example Poster",
  "names": [
    {
      "name": "Example Name",
      "first_seen": "2026-10-01T09:00:00Z",
      "last_seen": "2026-10-03T09:00:00Z",
      "current": false
    },
    {
      "name": "Example Poster",
      "first_seen": "2026-10-03T09:30:00Z",
      "last_seen": "2026-10-05T12:00:00Z",
      "current": true
    }
  ],
  "is_bot": false,
  "gone": false,
  "source_identities": [
    "work:U0EXAMPLE01"
  ]
}
```

For a `kind: slack` instance a native ID is a Slack user ID or, for a message
posted by a bot with no user behind it, the bot's `B…` ID (with `is_bot`
`true`). A message with neither is attributed to the native ID `unattributed`,
so a poster such as `work:unattributed` can appear. It is not a Slack user: it
collects those messages, has no name, and its `is_bot` and `gone` are `null`.

## Poster list semantics

One poster is one result under the
[Shared pagination contract](pagination.md).

- **Order.** Poster ID ascending, bytewise, the only order.
- **Filters** combine with AND, and the cursor carries them, with `k` and
  `max_total`:
  - `bot` keeps posters whose bot flag equals the value; an unknown flag
    matches neither value.
  - `source` keeps posters of one instance, by instance name (`work`), never
    kind (`jsonl`). A name matching no instance gives an empty page, not an
    error; an empty value is a validation error.
  - `include_gone` defaults to `true`; `false` excludes only posters whose
    `gone` is `true`.
- **Changes during a chain.** Each page resumes strictly after the last poster
  ID delivered, so a chain never repeats or skips a poster, even when names,
  flags or gone-ness change. A poster created mid-chain appears in it if and
  only if its ID sorts after the cursor position.

## Poster lookup results

One candidate per matching poster, ranked as in [Name matching](#name-matching):

| Field | Type | Notes |
|-------|------|-------|
| `poster_id` | string | The poster ID, `<instance>:<native-id>`. |
| `matched_name` | string | The best-matching name, as recorded. It can be a past name. |
| `matched_name_is_current` | boolean | `true` when `matched_name` is the current name. |
| `current_name` | string or `null` | The current name; `null` when unknown. Shows who a matched past name belongs to now. |
| `score` | number | The matched name's score, `0.30` to `1`, exact in JSON (for example `0.8166666666666667`). |
| `match_kind` | string | `exact`, `prefix`, `substring`, `typo`, `phonetic` or `ngram`. |

```json
{
  "results": [
    {
      "poster_id": "work:U0EXAMPLE01",
      "matched_name": "Mike",
      "matched_name_is_current": true,
      "current_name": "Mike",
      "score": 0.6,
      "match_kind": "phonetic"
    },
    {
      "poster_id": "work:U0EXAMPLE02",
      "matched_name": "Mick",
      "matched_name_is_current": true,
      "current_name": "Mick",
      "score": 0.6,
      "match_kind": "phonetic"
    }
  ],
  "has_more": false,
  "more_beyond_budget": false
}
```

- **Page shape.** `results` is `[]` when nothing matches; no `total_matching`
  and no `request_id`.
- **No auto-pick.** Posters tied on score are all returned, in poster-ID order;
  no field marks a chosen poster.
- **Paging** is keyed on score, then poster ID: each page resumes strictly
  after the last candidate's. The cursor carries the name as given, the exact
  flag, `k` and `max_total`. A chain over unchanged names delivers every
  candidate once, in order, including across a page boundary inside a group of
  equal scores.
- **Open records.** No visibility filter: every caller gets identical
  candidates, in every mode and caller state, and a lookup is never refused for
  who is asking.

## Name matching

How a lookup turns a name into ranked candidates. Matching uses only the names
recall has recorded: no name embeddings and no nickname table, so the embedder
is never called, and a nickname sharing no spelling or sound with a name is not
found.

**Normalization.** The query and every recorded name are compared in one
lookup form, produced in this order:

1. Unicode compatibility normalization (NFKC);
2. case folding;
3. removal of combining accents (`é` becomes `e`);
4. trimming, and collapsing every run of internal whitespace to one space;
5. removal of one leading `@`, then trimming again, so `@mike`, `@ mike` and
   ` Mike ` all become `mike`.

A query empty after normalization (whitespace only, a lone `@`) is rejected,
never answered with an empty page. Lengths are counted in code points. The
tokens of a lookup form are its space-separated parts.

**Scoring table.** Each name gets the score of the best kind it reaches. Best
first, for a one-token query:

| Kind | Matches when | Score | Range |
|------|--------------|-------|-------|
| `exact` | The query equals the whole name. | `1.00` | `1` |
| `prefix` | The name, or one of its tokens, starts with the query. | `0.90 + 0.05 × (query length ÷ length of the name or token it starts)`, the highest over the name and its tokens | above `0.90`, up to `0.95` |
| `substring` | The name contains the query somewhere other than the start of the name or a token. | `0.80 + 0.05 × (query length ÷ name length)` | above `0.80`, below `0.85` |
| `typo` | The Damerau–Levenshtein distance `d` (an adjacent transposition is one edit) between the query and the name, or a token of it, is at least 1 and within the allowance; the smallest `d` counts. | `0.75 − 0.05 × d` | `0.70` (1 edit) or `0.65` (2 edits) |
| `phonetic` | A Double Metaphone code of the query equals a code of the name or of a token of it. | `0.60` when primary code equals primary code; `0.55` for any other pair of codes | `0.60` or `0.55` |
| `ngram` | The character-trigram sets of the query and the whole name share at least one trigram (each string padded with two leading spaces and one trailing space). | `0.50 × ` the Dice coefficient of the two sets | above `0`, up to `0.50` |

- **Typo allowance**, from the code-point length of the shorter string: `0`
  edits below 3, `1` edit from 3 to 5, `2` edits from 6.
- **Double Metaphone** codes are the primary and alternate codes, four
  characters, over A–Z only; a name in another script never matches
  phonetically.
- **The bands do not overlap** for a one-token query, so `match_kind` states the
  match quality. **Only a whole-name exact match scores `1`**; a prefix tops out
  at `0.95` even when the query is a whole token of the name.

**Multi-token queries.** A query with several tokens is scored as a whole by
the table, and also token by token: each query token takes its own best score
against the name. When every token scores above zero, the combined score is
the exact mean of the token scores, capped at `0.95`, and its kind is the
lowest token kind, never above `prefix`. It replaces the whole-query score only
when strictly higher. Bands can overlap for multi-token scores; the kind still
reports the weakest token.

**Poster score.** A poster scores its best-matching name, past names included.
Among equal-scoring names, `matched_name` is the current name first, then the
more recently observed, then the bytewise-smaller.

**Threshold and order.** A poster is returned when its exact score is at least
`0.30` (`0.30` itself included). Results are ordered by score as reported,
descending, then poster ID ascending, bytewise, so two scores that report as
the same number are ordered by poster ID. The order is identical on both
surfaces, every run and every caller, and is the order paging resumes by.

These values and the threshold change only together with a recorded name-eval
run, under the [tuning rule](../architecture/name-matching.md#8-tuning-rule).

### Exact mode

With `--exact` / `exact: true`, only names whose lookup form equals the query's
match, each scoring `1` with `match_kind` `exact`. Tie-breaks, order and paging
are a fuzzy lookup's, so posters sharing a name come back as a ranked list. A
poster matched through a past name reports `matched_name_is_current: false`
and its `current_name`.

### Worked example

Two posters are named `Mike` (`work:U0EXAMPLE01`) and `Mick`
(`work:U0EXAMPLE02`). The query `mycc` is three edits from `Mike`, past any
typo allowance, but `mycc` and `Mike` share the primary Double Metaphone code
`MK`, so `Mike` scores `0.60` `phonetic`. `Mick` codes `MK` too and ties. Both
are returned, ordered by poster ID; neither is picked. With `--exact`, `mycc`
matches neither, and `Mike` returns only `work:U0EXAMPLE01` at `1` `exact`.

## Poster availability and logging

- **Independent of path health.** Embedder, chunker, connector
  and upgrade state do not affect the poster operations, and they never refuse
  on caller identity or configuration. The CLI commands answer even under a
  config problem; `recall serve` does not start then
  ([`recall serve`](operator-commands.md#recall-serve)), so the MCP tools are
  unavailable until it is fixed.
- **Read-only CLI state access** requires the
  [state-directory prerequisites](../operator/setup.md#1-state-directory).
- **No query log.** No `query_log` rows and no `request_id`. Rejections are
  recorded in `invocation_log` under the classes below.
- **The stdio bridge** lists and forwards the poster tools like every other.

## Poster errors

On the CLI the text follows `recall: ` on stderr and the exit code is 1; on MCP
it is a tool error after the tool-name prefix. The last column is the
`invocation_log` class (see the
[evidence contract](../operator/query-log.md#the-invocation-log--evidence-contract)).

| Case | CLI | MCP | `invocation_log` |
|------|-----|-----|------------------|
| Cursor with fresh parameters | `recall: --cursor is exclusive with fresh-query parameters; remove: --bot, --k` | `recall_poster_list: cursor is exclusive with fresh-query parameters; remove: bot, k` | `cli_validation` / `mcp_handler` |
| `k` below 1 | `recall: --k: must be >= 1 (got 0)` | `recall_poster_list: k must be >= 1 (got 0)` | `cli_validation` / `mcp_handler` |
| `k` above 1000 | `recall: --k: must be <= 1000 (got 1001)` | `recall_poster_list: k must be <= 1000 (got 1001)` | `cli_validation` / `mcp_handler` |
| `max_total` below 1 | `recall: --max-total: must be >= 1 (got 0)` | `recall_poster_list: max_total must be >= 1 (got 0)` | `cli_validation` / `mcp_handler` |
| Empty `source` | `recall: --source: must not be empty` | `recall_poster_list: source must not be empty` | `cli_validation` / `mcp_handler` |
| Malformed poster ID | `recall: <poster-id>: malformed poster ID "bad": missing ':' between instance and native ID` | `recall_poster_get: poster_id: malformed poster ID "bad": missing ':' between instance and native ID` | `cli_validation` / `mcp_handler` |
| Unknown poster ID | `recall: poster not found: work:U0EXAMPLE01` | `recall_poster_get: poster not found: work:U0EXAMPLE01` | Not a rejection; no row |
| Cursor that is not a poster-list cursor | `recall: --cursor: issued by a different operation; re-issue the query from page 1` | `recall_poster_list: cursor: issued by a different operation; re-issue the query from page 1` | Not a rejection; no row |
| Lookup without a name or cursor | `recall: <name>: required on a fresh lookup` | `recall_poster_lookup: name: required on a fresh lookup` | `cli_validation` / `mcp_handler` |
| Lookup name empty after normalization | `recall: <name>: must not be empty after normalization` | `recall_poster_lookup: name: must not be empty after normalization` | Not a rejection; no row |
| Lookup cursor with fresh parameters | `recall: --cursor is exclusive with fresh-query parameters; remove: <name>, --exact, --k, --max-total` | `recall_poster_lookup: cursor is exclusive with fresh-query parameters; remove: name, exact, k, max_total` | `cli_validation` / `mcp_handler` |
| Cursor that is not a poster-lookup cursor | `recall: --cursor: issued by a different operation; re-issue the query from page 1` | `recall_poster_lookup: cursor: issued by a different operation; re-issue the query from page 1` | Not a rejection; no row |
| Unknown flag or parameter, wrong value type, extra argument, missing `<poster-id>` | The flag parser's error | `<tool>: invalid arguments: …` | `cli_parse` / `mcp_schema` |

- The `k` and `max_total` rows apply to the lookup in the same words, after
  `recall_poster_lookup: ` on MCP.
- Offenders are named in the order of
  [Cursor exclusivity](pagination.md#cursor-exclusivity). An empty `name`
  (`""`) counts as given: it is an offender beside a cursor, and without one it
  gets the empty-after-normalization error.
- A lookup has at most one positional; a second is the flag parser's error.
- The malformed-ID reason after the quoted value names what is wrong with it.
- A cursor that cannot be decoded at all gets the other
  [malformed-cursor](pagination.md#malformed-or-version-mismatched-cursor)
  texts in the same `--cursor: …` / `<tool>: cursor: …` form.
