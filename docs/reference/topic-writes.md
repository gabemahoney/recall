# Topic writes

The six [Topic](topic-overview.md) writes and their MCP tools. Each follows
[What every Topic command shares](topic-overview.md#what-every-topic-command-shares),
reports the state results of
[Topic write results and retries](topic-overview.md#topic-write-results-and-retries),
and is all or nothing: one refusal rejects the whole call and changes nothing.
Every write takes `--owner` / `owner` (admin only, then required), `--intent` /
`intent`, `--json` and the global flags.

## `recall topic add`

```
recall topic add <key> [<value>...] [--values-file <path>]
                 [--owner <id>] [--intent <text>] [--json]
                 [--state-dir <path>]
                 [--principal <id> | --principal-env <VAR>]
```

Add values to one of the caller's Topics, named by `key`. The first add of a
key creates the Topic, subject to the Topic cap, with the key as written
(trimmed) as its display key. A later add through any key of the Topic appends
in call order, is not subject to the Topic cap, and never changes the display
key. Values are distinct by exact bytes within a Topic.

| Argument or flag | MCP parameter | Notes |
|------------------|---------------|-------|
| `<key>` | `key` | Required, the first argument. The empty string is a supplied key, refused by the key rules. |
| `<value>...` | `values` | The arguments after the key. |
| `--values-file <path>` | `values` | More values after the arguments, from the file or standard input (`-`), split on U+0000 ([Topic input](topic-data.md#topic-input)). At least one value must come from the two together. |
| `--owner <id>` | `owner` | An admin add [counts against the target](#admin-writes). |

Every position, duplicates included, reports `stored`: the exact value is live
in the addressed Topic at completion. The values are in the lexical index when
the call returns, and the add never embeds. [Read-bound adds](#large-adds) can
be staged.

The table has only `POSITION` and `OUTCOME`, one row per supplied position, and
`--json` prints only `{"outcomes":["stored",...]}`. An add and its unchanged
repeat:

```
$ recall --principal work:U0EXAMPLE01 topic add "Example Person" "likes tea" "likes cats"
POSITION  OUTCOME
0         stored
1         stored
$ recall --principal work:U0EXAMPLE01 topic add "example person" "likes tea" "likes cats"
POSITION  OUTCOME
0         stored
1         stored
```

Values from standard input:

```
printf '%s\0' "likes tea" "likes cats" | recall --principal work:U0EXAMPLE01 topic add "Example Person" --values-file -
```

The command takes any number of arguments. Its refusals are the catalogue rows
marked `add`. Apart from the two per-call limits, the tier 7 and 9 checks apply
only to what the call newly writes, so an add made only of values already
stored passes them ([Caps](topic-data.md#caps)).

### `recall_topic_add`

The parameters are in the table above; `values` is the whole list, counted by
the per-call limits by its elements and their raw text bytes. Example result:

```json
{
  "outcomes": [
    "stored",
    "stored"
  ]
}
```

Serve cancels the write when the call's HTTP request ends
([Large adds](#large-adds)).

## `recall topic remove`

```
recall topic remove <key> [<value>...] [--values-file <path>]
                    [--owner <id>] [--intent <text>] [--json]
                    [--state-dir <path>]
                    [--principal <id> | --principal-env <VAR>]
```

Remove values from one of the caller's Topics, named by any of its keys, in any
case. Each value is matched by its exact bytes: no removal by position, no
trimming or case folding. Removing the last value deletes the Topic, with its
keys. A key that names no Topic is not an error, and the call never creates
anything. The arguments are `add`'s, values matched rather than stored.

Every position reports `not_stored`, including duplicates, values already
absent and a missing addressing Topic; the result does not say whether the
Topic existed or was deleted. The requested values are gone from every read and
from usage the moment the call returns. Remove checks no cap and no bound, so a
bot over every limit can remove; only the two per-call limits apply. A remove
whose checks exceed a transaction's read bounds is
[staged](#removing-values-and-deleting-topics).

The table and `--json` are `add`'s, with `not_stored`:

```
$ recall --principal work:U0EXAMPLE01 topic remove "Example Person" "likes tea" "likes cats"
POSITION  OUTCOME
0         not_stored
1         not_stored
```

Its refusals are the catalogue rows marked `remove`, with no cap or bound text.
A value that is not valid is refused even though it could not be in any Topic.

### `recall_topic_remove`

`recall_topic_add`'s parameters, with `values` matched by exact bytes; the
result is `{"outcomes":["not_stored",...]}`, and the write is cancelled when
its request ends.

## `recall topic delete`

```
recall topic delete <key> [--owner <id>] [--intent <text>] [--json]
                    [--state-dir <path>]
                    [--principal <id> | --principal-env <VAR>]
```

Delete one of the caller's Topics, named by any of its keys in any case, with
every key and value it holds. It is one transaction however large the Topic,
and never makes the bot's other writes wait; its effect on reads, usage and the
freed keys is in
[Removing values and deleting Topics](#removing-values-and-deleting-topics). A
key that names no Topic also gives `state: absent`, so a repeat returns the
same result. Delete checks no cap or bound.

`<key>` (`key`) is the one argument; a second is
`recall: topic delete: too many arguments`. Text output is only
`state: absent`, and `--json` only `{"state":"absent"}`:

```
$ recall --principal work:U0EXAMPLE01 topic delete "example person"
state: absent
$ recall --principal work:U0EXAMPLE01 topic delete "example person"
state: absent
```

Its refusals are the catalogue rows marked `delete`.

### `recall_topic_delete`

Parameters `key`, `owner` and `intent`; the result is `{"state":"absent"}`, and
the write is cancelled when its request ends.

## `recall topic alias-add`

```
recall topic alias-add <key> [<alias>...] [--aliases-file <path>]
                       [--owner <id>] [--intent <text>] [--json]
                       [--state-dir <path>]
                       [--principal <id> | --principal-env <VAR>]
```

Give one of the caller's Topics, named by any of its keys, more keys. Each alias
becomes a key equal to the others, after them in call order, in the form
written ([Keys and aliases](topic-data.md#keys-and-aliases)). Alias add never
creates a Topic. A new alias is matched by lexical search the moment the call
returns.

| Argument or flag | MCP parameter | Notes |
|------------------|---------------|-------|
| `<key>` | `key` | Required, the first argument. Any key of the Topic, in any case. |
| `<alias>...` | `aliases` | The arguments after the key. |
| `--aliases-file <path>` | `aliases` | More aliases, with the [Topic input](topic-data.md#topic-input) rules. At least one alias must come from the two together. |
| `--owner <id>` | `owner` | An admin alias add [counts against the target](#admin-writes). |

Each position reports `set` when its folded key belongs to the addressed Topic,
including repeated and existing aliases. A missing addressing Topic gives
`not_set` at every position: the addition was not achieved, which does not mean
the alias is unused elsewhere. An alias that is a key of another of the bot's
Topics is refused, not skipped. Alias bytes count toward storage, each new
alias is checked against `max_key_bytes`, and
[the alias-add bound](topic-data.md#the-alias-add-bound) can refuse a call within
every cap. A call whose checks exceed a transaction's read bounds is
[staged](#staged-alias-adds), with the same results.

The table and `--json` are `add`'s, with `set` and `not_set`:

```
$ recall --principal work:U0EXAMPLE01 topic alias-add "Example Person" "Example Alias" "EXAMPLE ALIAS"
POSITION  OUTCOME
0         set
1         set
$ recall --principal work:U0EXAMPLE01 topic alias-add "example alias" "Example Alias" "EXAMPLE ALIAS"
POSITION  OUTCOME
0         set
1         set
$ recall --principal work:U0EXAMPLE01 topic alias-add "Nobody Here" "Example Alias"
POSITION  OUTCOME
0         not_set
```

Aliases from standard input:

```
printf '%s\0' "Example Alias" "Another Alias" | recall --principal work:U0EXAMPLE01 topic alias-add "Example Person" --aliases-file -
```

Its refusals are the catalogue rows marked `alias-add`. A key that names no
Topic is refused only at tiers 1 to 5 and by the per-call limits; every other
check needs the Topic. An alias that is already a key of another Topic is left
out of the tier 7 size checks, so the call reports the conflict, and one already
a key of this Topic is not new; a call that adds nothing checks no cap. The
conflict text does not name the alias.

### `recall_topic_alias_add`

The parameters are in the table above; the result is
`{"outcomes":["set",...]}`, and the write is cancelled when its request ends.
Example arguments:

```json
{"key": "Example Person", "aliases": ["Example Alias", "example person"]}
```

## `recall topic alias-remove`

```
recall topic alias-remove <key> [<alias>...] [--aliases-file <path>]
                          [--owner <id>] [--intent <text>] [--json]
                          [--state-dir <path>]
                          [--principal <id> | --principal-env <VAR>]
```

Remove keys from one of the caller's Topics, named by any of its keys; the key
that names the Topic may be among those removed. Keys match case-insensitively,
and a key of another Topic is never touched. Removing the display key makes the
next key its display key, and the last key cannot be removed. The removed keys
stop matching everywhere, lexical search included, the moment the call returns,
and are free for any Topic of the bot. The arguments, flags and parameters are
`alias-add`'s, with the keys to remove as the aliases.

Every position reports `not_set`: its folded key is not a key of the addressed
Topic at completion, including duplicates, missing keys, a missing addressing
Topic and a repeated removal of the addressing alias itself. The result does not
say whether the surviving Topic was deleted. An alias remove is one transaction
and never makes the bot's other writes wait. It checks no cap and no bound; only
the per-call limits apply, and a call that would leave the Topic with no keys is
refused. The Topic below held `Example Person` and `Example Alias`:

```
$ recall --principal work:U0EXAMPLE01 topic alias-remove "Example Person" "example alias" "Unknown Key"
POSITION  OUTCOME
0         not_set
1         not_set
$ recall --principal work:U0EXAMPLE01 topic alias-remove "Example Person" "EXAMPLE PERSON"
recall: aliases: removing every key of the Topic is not allowed; delete the Topic instead
```

Its refusals are the catalogue rows marked `alias-remove`; a key that names no
Topic is refused only at tiers 1 to 5 and by the per-call limits.

### `recall_topic_alias_remove`

`recall_topic_alias_add`'s parameters; the result is
`{"outcomes":["not_set",...]}`, and the write is cancelled when its request
ends. Example arguments:

```json
{"key": "Example Person", "aliases": ["Example Alias", "Unknown Key"]}
```

## `recall topic merge`

```
recall topic merge <into-key> <from-key> [--owner <id>] [--intent <text>]
                   [--json] [--state-dir <path>]
                   [--principal <id> | --principal-env <VAR>]
```

[Merge two Topics](#merging-topics) of one owner atomically, keeping the
into-Topic's display key. Either argument may name any key of its Topic, in any
case, and both follow the key rules. A merge cannot be undone.

| Argument | MCP parameter | Notes |
|----------|---------------|-------|
| `<into-key>` | `into_key` | Required by the call. Any key of the Topic that survives. |
| `<from-key>` | `from_key` | Required by the call. Any key of the Topic merged away. |

Zero or one argument parses, the missing one being a tier 5 refusal; more than
two is `recall: topic merge: too many arguments`.

The result is `{"outcome":"merged"}` when both keys currently identify the same
live Topic, joined by this attempt or already together; otherwise
`{"outcome":"not_found","missing":...}`, with `missing` equal to `into_key`,
`from_key` or `both`. Both exit 0. Without `--json` the output is only
`outcome: <outcome>` and, for `not_found`, `missing: <parameter>` on the next
line. Starting from these Topics:

```sh
recall --principal work:U0EXAMPLE01 topic add "Example Person" "likes tea"
recall --principal work:U0EXAMPLE01 topic alias-add "Example Person" "Example Alias"
recall --principal work:U0EXAMPLE01 topic add "Example Nickname" "likes tea" "likes cats"
```

```
$ recall --principal work:U0EXAMPLE01 topic merge "Example Alias" "Example Nickname"
outcome: merged
$ recall --principal work:U0EXAMPLE01 topic merge "Example Person" "Example Nickname"
outcome: merged
$ recall --principal work:U0EXAMPLE01 topic merge "Example Person" "Example Missing"
outcome: not_found
missing: from_key
```

`topic list` now shows one Topic, `Example Person`, with aliases
`Example Alias` and `Example Nickname`; `topic get "Example Alias"` shows
`likes tea`, then `likes cats`.

Its refusals are the catalogue rows marked `merge`: tiers 1 to 5, then only the
merge bound, for two different existing Topics. No cap is checked, so merge
works over lowered caps, and it has no tier 6, 8 or 9 refusal.
[Staged merges](#staged-merges) have the same results and refusals.

### `recall_topic_merge`

Parameters `into_key`, `from_key`, `owner` and `intent`, for example:

```json
{"into_key":"Example Alias","from_key":"Example Nickname"}
{"into_key":"Example Alias","from_key":"Example Nickname","owner":"work:U0EXAMPLE01","intent":"combine these Topics"}
```

The result is `{"outcome":"merged"}` or the `not_found` object, both non-error
tool results. The write is cancelled when its request ends, abandoning an
unfinished stage.

## Admin writes

An admin write names the owner with `owner` and has the owner's own results and
errors. An add or alias add counts against the target's caps. A well-formed but
mistyped target is not refused: the add creates its first Topic under that
identity, which a bot of that identity would own, so check the poster ID first.
Admin removes such Topics as it reclaims any bot's space
([Removing values and deleting Topics](#removing-values-and-deleting-topics)).

## Merging Topics

A merge folds the from-Topic into the into-Topic. The into-Topic's values keep
their positions and the from-Topic's other values follow in their order. A
byte-identical value collapses into the into-Topic's copy, and its count and
bytes leave usage at once. The from-Topic's keys follow the into-Topic's as
aliases; the display key stays. The from-Topic no longer exists, so the Topic
count drops by one and a new Topic can be created at once, and all its keys now
address the survivor. Admin merges a named owner's Topics with identical checks
and results.

Two keys already identifying the same live survivor confirm `merged`;
`not_found` changes nothing. A repeat works while deferred source placement
remains, after an inline source retirement, and after deferred clean-up. No
source record is kept as a receipt: missing or reassigned keys are resolved in
the current state and cannot receive historical success. Only
[the merge bound](topic-data.md#the-merge-bound) can refuse two different
existing Topics. Every read reflects a merge when the call returns, whatever the
Topics' sizes; lexical search matches the merged keys at once, semantic search
catches up in the background ([Search modes](topic-reads.md#search-modes)), and
message search is unaffected.

## Removing values and deleting Topics

Removed values and deleted Topics vanish from every `get`, `list` and `owners`
result and from usage the moment the call returns, and usage drops by the
values, their bytes and, for a delete, the key bytes. The rows are reclaimed
later by background clean-up in `recall serve`, which changes nothing a caller
sees (see [Topic writes and space](../operator/topics-config.md#topic-writes-and-space)). A key
freed by a delete can name a new Topic, whose first add sets its display key.

A remove whose checks fit a transaction's read bounds uses one transaction.
Otherwise it is staged like a [large add](#large-adds): the bot's other Topic
writes wait for it, it changes nothing visible until it finishes, and one that
is interrupted leaves every value in place. The results are the same either
way.

Admin removes and deletes for one owner at a time, naming it with `owner`. To
reclaim a retired bot's space, or remove the Topics a mistyped target created,
admin lists the bot's Topics (`recall topic list --owner`) and deletes them one
at a time; there is no bulk delete.

## Large adds

A permitted add is staged when its checks would exceed a transaction's read
bounds; otherwise it uses one transaction. A staged write makes the bot's other
Topic writes wait until it finishes, with no time limit, and a write behind
several waits for all of them. Reads never wait, other bots' writes never wait,
and message search keeps answering. A waiting write is not refused: it runs when
the staged one finishes and answers as it would have without the wait.

A staged add answers exactly as a smaller add: the same result, positions and
errors in the same order. Nothing it stores is visible until it finishes, and
an interrupted add leaves nothing visible:

- A killed `recall topic add` process holds the bot's other writes for about
  30 seconds after the add's last renewal of its claim, then they proceed.
- An MCP caller that cancels its call, closes its session or drops its HTTP
  connection before the result is written releases them at once: serve cancels
  a Topic write the moment the call's HTTP request ends, and no client header
  can trigger or suppress that. A `recall mcp-stdio` bridge does the same when
  its client closes stdin, and a killed bridge drops its connection, which
  serve notices. Other tools are unaffected.

Waiting is per bot. How it is built and bounded is in
[Topic writes and space](../operator/topics-config.md#topic-writes-and-space).

## Staged alias adds

An alias add whose checks would exceed a transaction's read bounds is staged
like a [large add](#large-adds), with the same waiting, cancelling and holding
rules, and returns the results, positions and errors the same call would as one
transaction. None of its new keys is visible until it finishes, and an
interrupted one leaves every key as it was. Alias remove is never staged.

## Staged merges

A merge whose from-Topic holds more than 1,000 live values is staged like a
[large add](#large-adds), with the same waiting, cancelling and killed-process
rules; a smaller merge can stage too when its checks would exceed a
transaction's read bounds. Staged and single-transaction merges have the same
results and refusals, and neither Topic changes in any read until the merge
finishes.
