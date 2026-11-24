# Topic reads

The five [Topic](topic-overview.md) reads and their MCP tools. Each follows
[What every Topic command shares](topic-overview.md#what-every-topic-command-shares),
and its refusals are the [catalogue](topic-overview.md#errors) rows marked for it.
`get`, `search`, `list` and `owners` page by the
[Shared pagination contract](pagination.md); what a chain guarantees is in
[Topic pagination](#topic-pagination). Their parameters other than `cursor` are
fresh, and a cursor is exclusive with all of them
([Cursor exclusivity](pagination.md#cursor-exclusivity)). Admin must name the
owner with `--owner` / `owner` unless a cursor is given; a well-formed but
unknown target reads like a bot with no Topics. Values and keys are exact in
`--json`, so use it when reading them back to act on them.

Every paged read prints a trailer: `--- (no more results)` on the final page,
`--- more results available; resume with --cursor <c>` when `has_more` is true,
and the `--- delivery budget (max-total) reached; …` line when `max_total` ended
the chain with results left. To continue, pass the cursor alone, for example
`recall --principal work:U0EXAMPLE01 topic get --cursor <c>`. In JSON, `cursor`
is present only when `has_more` is true.

## `recall topic get`

```
recall topic get [<key>] [--k <n>] [--max-total <n>] [--cursor <c>]
                 [--owner <id>] [--intent <text>] [--json]
                 [--state-dir <path>]
                 [--principal <id> | --principal-env <VAR>]
```

Read one of the caller's Topics back: its display key, its aliases and its
values, byte for byte, in the order they were added, a page at a time.

| Argument or flag | MCP parameter | Default | Notes |
|------------------|---------------|---------|-------|
| `<key>` | `key` | — | Required without a cursor, and then at most one argument. Any key of the Topic, in any case; the empty string is refused by the key rules. |
| `--k <n>` | `k` | `25` | Values per page, at most `1000`. |
| `--max-total <n>` | `max_total` | unbounded | The most values the whole chain delivers; a default chain delivers all. |
| `--cursor <c>` | `cursor` | — | Continues a chain. |

The table is the lines `display key: <Go-quoted>` and `aliases: <aliases>`
(each alias Go-quoted, comma-separated, or `-` when there are none), then a
`VALUE` column of Go-quoted values in the order they were added, then the
trailer. A Topic that does not exist is not an error: it prints only
`--- Topic not found` and exits 0.

```
$ recall --principal work:U0EXAMPLE01 topic get "EXAMPLE PERSON"
display key: "Example Person"
aliases: -
VALUE
"likes tea"
"likes cats"

--- (no more results)
```

A `--k` or `--max-total` that is not a signed 64-bit integer is
`invalid value for flag --k` (or `--max-total`); MCP refuses it with a
[schema text](mcp.md#argument-validation).

### `recall_topic_get`

The parameters are in the table above. The result:

```json
{
  "found": true,
  "display_key": "Example Person",
  "aliases": [],
  "results": [
    {
      "value": "likes tea"
    },
    {
      "value": "likes cats"
    }
  ],
  "has_more": false,
  "more_beyond_budget": false
}
```

`display_key` and `aliases` are on every page, as read at that page. A key that
names no Topic is a result, not an error, with `found` false, no `display_key`
or `aliases` and no results:

```json
{
  "found": false,
  "results": [],
  "has_more": false,
  "more_beyond_budget": false
}
```

## `recall topic search`

```
recall topic search <text> [--key <key>] [--mode <mode>] [--k <n>]
                    [--max-total <n>] [--cursor <c>] [--owner <id>]
                    [--intent <text>] [--json] [--state-dir <path>]
                    [--principal <id> | --principal-env <VAR>]
```

Search the values of the caller's Topics by text, best match first, a page at a
time: every Topic, or one when `--key` names it. Matching and ranking are in
[Search modes](#search-modes).

| Argument or flag | MCP parameter | Default | Notes |
|------------------|---------------|---------|-------|
| `<text>` | `text` | — | Required without a cursor, and then at most one argument. Not empty or only whitespace, and valid UTF-8; for `semantic` and `hybrid`, at most 8,000 bytes. A text that begins with `-` goes after `--`. |
| `--key <key>` | `key` | every Topic | Searches only the Topic this key names, any key of it, in any case. The empty string is refused by the key rules. |
| `--mode <mode>` | `mode` | `semantic` | `semantic` ranks by meaning; `hybrid` fuses it with an any-word lexical match; `lexical` matches every query word. |
| `--k <n>` | `k` | `25` | Results per page, at most `1000`. |
| `--max-total <n>` | `max_total` | `100` | The most results the whole chain delivers. Unlike the other Topic reads, a default chain stops here and says so with the delivery-budget trailer. |
| `--cursor <c>` | `cursor` | — | Continues a chain. |

Within one Topic (`--key`) the table has the columns `SCORE` and `VALUE`.
Across Topics it has `SCORE`, `DISPLAY KEY` and `VALUE`, the display key being
the Topic's, never an alias. Scores print with four decimals, as `recall query`
prints them, and values and display keys are Go-quoted. On a small Topic store
a lexical score can print as `0.0000`, because FTS5 weights a word found in
more than half of a bot's rows at 1e-6; `--json` carries the exact score.
Semantic and hybrid pages print `--- not yet searchable: <n>` after the rows
and before the trailer, including on an empty page. A `--key` that names no
Topic is not an error: the command prints only `--- Topic not found` and exits
0.

```
$ recall --principal work:U0EXAMPLE01 topic search "tea" --mode lexical
SCORE   DISPLAY KEY       VALUE
0.9031  "Example Person"  "likes tea"

--- (no more results)
$ recall --principal work:U0EXAMPLE01 topic search "tea" --key "Example Person" --mode lexical
SCORE   VALUE
0.9031  "likes tea"

--- (no more results)
```

With semantic search on, semantic is the default; hybrid also includes lexical matches:

```
recall --principal work:U0EXAMPLE01 topic search "warm drink"
recall --principal work:U0EXAMPLE01 topic search "warm drink" --mode hybrid
```

The parse errors name the defined flags, `--key`, `--mode` and `--k` among
them. The 8,000-byte limit follows the effective mode, the one given or else
`semantic`: an over-limit text beside an invalid mode gets the mode error, and a
`lexical` search has no such limit. Tier 6 follows every tier 5 check, and the
whole-query refusal follows every other check and never truncates the text.
Message-side conditions never refuse a Topic search; the database and embedder
rules are in
[Topic availability](../operator/availability.md#topic-availability).

### `recall_topic_search`

The parameters are in the table above. `mode` has no enum in the schema, so a
bad mode is the call's refusal, not a schema error. It is a read: the bridge
retries it once, and serve does not cancel it when the request ends. Example
arguments, across Topics and within one:

```json
{"text": "warm drink", "mode": "hybrid"}
{"text": "warm drink", "mode": "hybrid", "key": "Example Person"}
```

A search across Topics returns:

```json
{
  "results": [
    {
      "value": "likes tea",
      "score": 0.01639344262295082,
      "display_key": "Example Person"
    }
  ],
  "has_more": false,
  "more_beyond_budget": false,
  "not_yet_searchable": 1
}
```

`found` appears only within one Topic (a `key`, or a cursor that follows one):
`true` with the results, or `false` with no results when the key names no
Topic, which is a result and not an error. `display_key`, never an alias,
appears only on results of a search across Topics. `not_yet_searchable` is on
every semantic and hybrid page, including 0, and absent on lexical pages.

## `recall topic list`

```
recall topic list [--k <n>] [--max-total <n>] [--cursor <c>]
                  [--owner <id>] [--intent <text>] [--json]
                  [--state-dir <path>]
                  [--principal <id> | --principal-env <VAR>]
```

List the caller's Topics by folded display key, each with its aliases and its
number of values, a page at a time, with the caller's usage. It takes no
positional argument, and its flags and parameters are `get`'s without the key,
with the same defaults.

The table has the columns `DISPLAY KEY` (Go-quoted), `ALIASES` (each alias
Go-quoted, comma-separated, `-` when there are none) and `VALUES`, sorted by
folded display key in Unicode code-point order, then a blank line, the usage
line and the trailer. The usage line is the owner's whole usage, not the
page's:

```
$ recall --principal work:U0EXAMPLE01 topic list
DISPLAY KEY       ALIASES  VALUES
"Example Person"  -        2

--- usage: 1 of 100 Topics, 2 of 25000 values, 33 of 26214400 bytes

--- (no more results)
```

### `recall_topic_list`

The result, with `usage` the [`recall_topic_usage`](#recall_topic_usage)
object:

```json
{
  "results": [
    {
      "display_key": "Example Person",
      "aliases": [],
      "values": 2
    }
  ],
  "usage": {
    "topics_used": 1,
    "topics_limit": 100,
    "values_used": 2,
    "values_limit": 25000,
    "bytes_used": 33,
    "bytes_limit": 26214400
  },
  "has_more": false,
  "more_beyond_budget": false
}
```

## `recall topic usage`

```
recall topic usage [--owner <id>] [--intent <text>] [--json]
                   [--state-dir <path>]
                   [--principal <id> | --principal-env <VAR>]
```

Show one owner's Topic usage beside the limits in
[`topics.yaml`](../operator/topics-config.md). A bot reads its own
figures; admin must name the owner, and an owner with no Topics reads as zeros.
It takes no positional argument and does not page. The table has the columns
`USAGE`, `USED` and `LIMIT` and the rows `topics`, `values` and `bytes`. With
the default limits and no Topics:

```
$ recall --principal work:U0EXAMPLE01 topic usage
USAGE   USED  LIMIT
topics  0     100
values  0     25000
bytes   0     26214400
```

`topics` counts the owner's Topics, `values` its values, and `bytes` the bytes
of its values plus its Topic keys. The limits are `max_topics`, `max_values`
and `max_storage_bytes`, or their defaults `100`, `25000` and `26214400`. All
six figures come from one database state.

An admin call names the owner:

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
  recall topic usage --principal-env ADMIN_CALLER --owner work:U0EXAMPLE01
```

The only availability refusal is `database unavailable`, and the command never
embeds. A missing database reads as zeros and is never created for usage or
logging. Usage reads through a read-only open, which may leave empty `-shm` and
`-wal` files; after its outcome, [Topic query logging](topic-overview.md#topic-query-logging)
may open an existing database for its log row. The call never marks a state
directory a connector deployment or prints the disabled-mode warning.

### `recall_topic_usage`

Parameters `owner` and `intent`. The result is the six figures:

```json
{
  "topics_used": 0,
  "topics_limit": 100,
  "values_used": 0,
  "values_limit": 25000,
  "bytes_used": 0,
  "bytes_limit": 26214400
}
```

## `recall topic owners`

```
recall topic owners [--k <n>] [--max-total <n>] [--cursor <c>]
                    [--intent <text>] [--json]
                    [--state-dir <path>]
                    [--principal <id> | --principal-env <VAR>]
```

List the owners that hold at least one live Topic, with each owner's Topic,
value and byte counts, a page at a time. It is admin only: an accepted bot gets
`admin caller required`, with or without a cursor. It takes no target and no
positional argument. `--owner` / `owner` is parsed only to be refused: an admin
that supplies it, even empty, gets `owner: not accepted by this operation`, and
beside a cursor it is named by the exclusivity text instead. Its other flags
are `list`'s, with the same defaults: `--max-total` is unbounded, so a default
chain returns every owner.

The table has the columns `OWNER` (the identity as stored, not quoted),
`TOPICS`, `VALUES` and `BYTES`, each row's counts being
[`usage`](#recall-topic-usage)'s for that owner, sorted by identity bytewise,
then the trailer:

```
$ recall --principal-env ADMIN_CALLER topic owners
OWNER             TOPICS  VALUES  BYTES
work:U0EXAMPLE01  1       2       33
work:U0EXAMPLE02  3       10      412

--- (no more results)
```

`ADMIN_CALLER` is set as for `usage`. A cursor carries admin's marker and no
target, so the continuation is `recall topic owners --cursor <c>` with no other
parameter.

### `recall_topic_owners`

The result:

```json
{
  "results": [
    {
      "owner": "work:U0EXAMPLE01",
      "topics": 1,
      "values_used": 2,
      "bytes_used": 33
    }
  ],
  "has_more": false,
  "more_beyond_budget": false
}
```

## Search modes

`mode` is `lexical`, `semantic` or `hybrid`, and the default is `semantic`, as
in message search; `browse` and any other mode is refused.

**Semantic.** Matches by meaning over each value together with all its Topic's
keys, aliases and merged-in keys included: a query naming only an alias can
find the Topic's values. Every live in-scope value with a recorded vector from
the current Topic model ranks, with no similarity cutoff. Values without one are
absent and counted in `not_yet_searchable`, which uses the page's own snapshot
and the definition of the owner's [status field](status-callers.md#topic-block),
restricted to the search's scope. Removed values and deleted Topics never appear
after the removal or deletion returns.

After an alias add, alias remove or merge, lexical matching reflects the current
keys at once. With semantic search on, semantic matching catches up in the
background under the
[key-change freshness target](../operator/topics-config.md#key-change-freshness-target):
meanwhile each value keeps its existing vector and stays searchable on its
previous keys, with no gap or duplicate result, and never counts as
`not_yet_searchable`. Several quick changes settle on the final keys, and a
value removed or Topic deleted while awaiting re-embedding never reappears.

**Hybrid.** Fuses an any-word lexical match with semantic search by
reciprocal-rank fusion, as message hybrid does, with constant 60. A value
without a current-model vector can appear through its lexical match. An
unavailable embedder refuses hybrid; there is no lexical fallback.

During a model upgrade, semantic and hybrid search use the new model and count
values without a vector of it in `not_yet_searchable`
([Topics during a model upgrade](../operator/upgrade-and-availability.md#topics-during-a-model-upgrade)).
Each page embeds the query once, with truncation forbidden, outside the
background embedder gate; a backend that cannot take it whole gets the
too-long refusal, and the
[Topic query deployment rule](../operator/topics-config.md#topic-query-deployment-rule)
says how to configure its limits. With semantic search on, serve embeds new
and pending values in the background
([How Topics share the embedder](../operator/topics-config.md#how-topics-share-the-embedder));
failed values with a current-model vector stay eligible for ranking.

**What a lexical query matches.** The query is split on whitespace into words.
A value matches when every word appears in the value or in its Topic's keys, so
a query naming only a key, an alias included, returns all of that Topic's
values. Key changes apply from the moment their call returns, and message search
is unchanged by them. Matching ignores case and accents, with no full case
folding, so `person` finds `Persón`; key matching instead folds case fully and
keeps accents ([Keys and aliases](topic-data.md#keys-and-aliases)). A word made
only of punctuation or emoji is ignored, and a query made only of such words
matches nothing: an empty page, not an error. A value is searchable as soon as
its add returns.

**Scope.** Every Topic of the owner, each result carrying its Topic's display
key, or one Topic when `key` names any of its keys. A search never reads message
data, and message search never returns Topic data.

**Order.** By score descending, then the Topic's folded display key, then the
order the values were added, with no recency weighting. Semantic scores are
negated vector distances, so higher is closer; hybrid scores are fused ranks;
lexical scores are BM25 over the value and its Topic's keys, comparable to
message lexical search. Scores from different modes are not comparable. A repeat
over unchanged data returns the same results in the same order; scores may
shift while a large write or a background clean-up of the owner's is in
progress. The design is in
[topics-search.md](../architecture/topics-search.md#21-lexical-matching-and-scoring).

## Topic pagination

What a chain guarantees:

- **`list`:** every Topic present for the whole chain is returned exactly once,
  in folded display key order; a Topic whose display key changes during the
  chain (its display key removed), or that takes part in a merge mid-chain, may
  be skipped or repeated.
- **`get`:** the chain follows its Topic, and every value present for the whole
  chain is returned exactly once, in the order added. The display key and
  aliases are read again on every page, and the chain follows its Topic after
  its starting key is removed or later names another Topic. A chain whose Topic
  receives a merge continues: values moved in may or may not appear.
- **`owners`:** owners come in identity order, bytewise.
- **`search`:** results come in the [order of a search](#search-modes). Every
  page re-runs the search with the chain's frozen parameters and resumes after
  the last result, so a chain over unchanged data returns each match once, but
  one over changing data may skip or repeat results, including when values gain
  or lose vectors. A chain within one Topic follows it and reports not found if
  it is gone.
- **Staged writes:** a [staged](topic-writes.md#large-adds) add's Topics and
  values, a staged remove's removals and a staged merge's effects appear in no
  read until the write finishes, then in every read at once; a read never waits
  for it.

Each page is read from one snapshot. A Topic or value added during a chain
appears if it sorts after the chain's position (a value's position for `get`,
the folded display key for `list`, the identity for `owners`), and otherwise
not. During a chain:

- A value [removed](topic-writes.md#removing-values-and-deleting-topics) during
  a `get` chain is not shown on a later page.
- A `get` chain whose Topic is deleted, or merged away as the from-Topic,
  reports not found on its next page, even though its starting key may now name
  the survivor.
- A `list` chain keeps its place when a Topic is deleted and re-created under
  the same folded display key: the new Topic is listed in the old one's place,
  with the display key of its first add.
