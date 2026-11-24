# Topic data

What a [Topic](topic-overview.md) holds, how its keys and values are matched and
checked, and the limits a write is held to. The refusal texts are in the
[error catalogue](topic-overview.md#errors).

## Data model

An owner holds Topics. A Topic has one or more keys (an add creates it with its
display key as its only key; [alias add](topic-writes.md#recall-topic-alias-add)
gives it more) and a list of values in the order they were added. Within a
Topic byte-identical values are one value; the same bytes in two Topics are
two values. Values are kept until removed, never expired or evicted.

## Keys and aliases

A key names a Topic. recall trims Unicode whitespace from both ends and matches
keys by their NFC form with full case folding, so `Example Person`,
`EXAMPLE PERSON` and `  example person ` are one key, and so are `Straße` and
`STRASSE`. Nothing else is normalized: accents (`Example Persón` is another
key), internal whitespace and punctuation are kept. There is no fuzzy, phonetic
or prefix matching, and a key is never resolved to a person.

A key is refused when, after trimming, it is empty, is not valid UTF-8, or
holds a control or format character, checked in that order. The last covers
U+0000, a tab or newline inside a key, U+200B and U+202E, among others.

The display key is the written form from the add that created the Topic: the
trimmed key, byte for byte. An add through the same key in other casing appends
and never changes it. A key's bytes are those of its written form. A Topic's
key size is its keys' bytes plus one for each key after the first, which counts
toward [the embedding bound](#the-embedding-bound); storage usage counts each
key's bytes once, with the value bytes.

**Aliases.** A Topic can have several keys, all equal: any key addresses it in
`add`, `remove`, `delete`, `get`, `search` within a Topic and the alias
commands, matched by the folding above, so aliases are case-insensitive.

- **Order and display key.** Keys are in the order they joined: the creating
  add's key, then each alias in call order, as written. An alias in other casing
  of an existing key is not added again and never changes a written form.
  Removing the display key makes the oldest remaining key the display key.
  `get` and `list` show the display key and the other keys as aliases.
- **Another Topic's key.** An alias that is already a key of another of the
  owner's Topics, in any casing, is refused: merge the two Topics instead.
  Another owner's keys never conflict.
- **The last key** of a Topic cannot be removed; delete the Topic instead.
- **Removed keys** stop addressing the Topic at once, are free for any Topic of
  the owner, and stop matching in lexical search.
- **Caps.** Alias bytes count toward storage, each key once with no separator,
  and leave it at once on removal. A new alias is subject to `max_key_bytes`,
  `max_storage_bytes` and [the alias-add bound](#the-alias-add-bound); alias
  remove to none of them.

With semantic search on, key changes also trigger
[background semantic catch-up](topic-reads.md#search-modes).

## Values

A value is exact text: kept byte for byte, never trimmed, normalized or
repaired. A whitespace-only value is valid. A value is refused when it is
empty, is not valid UTF-8, or contains U+0000, checked in that order, the
lowest position first.

## Topic input

Values for `add` and `remove` come from their arguments after the key, then
from `--values-file <path>`, where `-` means standard input. The alias commands
take aliases the same way from `--aliases-file <path>`, and every rule below
holds for them with `aliases` in place of `values`. The two sources are
combined in that order and numbered from 0. Pass a few values as arguments and
large input through a file or standard input. MCP has none of these
conveniences: `values` or `aliases` is the whole list.

Items in a file or on standard input are separated by U+0000, and bytes are
taken exactly:

- One trailing U+0000 is dropped as a terminator.
- Content with no U+0000 is one item.
- A single U+0000 is one empty item, which is refused.
- Empty content adds nothing, so with no argument values the call is refused
  with `values: none given`.

`printf '%s\0' ...` writes items exactly. `echo` and a here-string add a
trailing newline, which becomes part of the last value (`likes tea` and
`likes tea` plus a newline are two values), so use `printf`:

```
printf '%s\0' "likes tea" "likes cats" | recall --principal work:U0EXAMPLE01 topic add "Example Person" --values-file -
```

adds exactly `likes tea` and `likes cats` as positions 0 and 1. A value that
begins with `-` goes after `--`:

```
recall --principal work:U0EXAMPLE01 topic add "Example Person" -- "-5 degrees"
```

**Per-call limits.** Each list write accepts at most 500 supplied items,
counted before deduplication: duplicates, items already present or absent, and
items addressing a missing Topic all count. Independently, the raw item text
totals at most 1,048,576 bytes (1 MiB), every item counted as received.
Separators and the transport envelope are outside that bound, and MCP applies
the same limits on both transports. Every item is still validated beyond
either bound, and the lowest-position invalid item wins before the limits.
Tier 7 checks the total bytes, then the item count, then the per-item size and
bound checks. Both limits apply to calls that write nothing, and the conflict
and owner-cap checks follow them.

Either overflow refuses the whole call without visible change. Split a larger
list into calls within both limits: each is independently atomic, with no
automatic splitting or atomicity across calls. 500 values of 1 KiB fit both
limits; only 256 values of the default maximum 4 KiB fit the byte bound.
Filling the default 25,000-value allowance takes at least 50 calls, or 98 at
that maximum value size, subject to the other caps.

Delete and merge address Topics rather than lists and are exempt from the item
limit. An alias change can still require re-embedding more than 500 existing
values in the background. Aliases are keys: they count toward key storage,
never the value quota. To remove values by their exact text, read them with
`--json`, which keeps each value exact.

## Caps

Five caps from [`topics.yaml`](../operator/topics-config.md) bound each
owner: `max_topics`, `max_values`, `max_storage_bytes`, `max_value_bytes` and
`max_key_bytes`. A call is checked only against what it newly writes: the key
cap against the key of a Topic it creates, the value cap against each new
value, the Topic cap against a Topic it creates, the value and storage caps
against the new values (and a created key's bytes). So an add made only of
values already in the Topic succeeds over a lowered cap, and a value stored
under an earlier, larger cap reports `stored`. Lowering a cap deletes nothing.
At a cap nothing is added or evicted: the add is refused, and works again once
there is room.

## The embedding bound

With semantic search on, each value is embedded together with its Topic's keys.
Writes enforce the bound even while off. The bound B is 8,000 bytes and the
overhead 64 bytes, the same for every model and deployment. For each newly stored value,

```
value bytes + the Topic's key size + 64 <= 8000
```

must hold, whichever key the add used. The sum rule of `topics.yaml` keeps
`max_key_bytes + max_value_bytes + 64` within B, but caps change and a Topic's
key size can exceed the current `max_key_bytes`, so an add can be refused within
every cap. For example, a Topic with a 4,000-byte key under
`max_value_bytes: 7000`: a 4,500-byte value passes the value cap and is refused
as `values[<i>]: 8564 bytes with the Topic's keys exceeds the 8000-byte
embedding bound` (4,500 + 4,000 + 64), while a 3,000-byte value is accepted. A
refused call changes nothing. For a Topic the add creates, the key size is the
new key's bytes. Operator context:
[the Topic query deployment rule](../operator/topics-config.md#topic-query-deployment-rule).

## The alias-add bound

Keys count toward the bound, so an alias add can break it for values the Topic
already holds. It is refused when

```
the Topic's largest live value + the key size it would have after the call + 64 > 8000
```

where the key size after the call is the Topic's keys' bytes plus the new
aliases' bytes plus one per key after the first. It is checked once, only when
at least one alias is new, so every value stays storable with every key, and it
can refuse within every cap. For example, with the default caps a Topic whose
largest value is 4,096 bytes can hold 3,840 bytes of key size. Fifteen keys of
255 bytes are 3,825 bytes plus 14 separators, 3,839; a sixteenth 255-byte alias
would make it 4,095 and is refused as
`aliases: 8255 bytes with the Topic's keys exceeds the 8000-byte embedding bound`
(4,096 + 4,095 + 64). A new alias over `max_key_bytes` is refused first, by its
position, and an alias that is a key of another Topic is left out of both
checks, so the call reports the conflict. Alias remove never fails the bound.

## The merge bound

For two different existing Topics, a merge is refused when:

```
the largest live value of either Topic + the merged key size + 64 > 8000
```

The merged key size is both Topics' key bytes plus one per key after the first.
For example, a 4,096-byte largest value and 3,900 bytes of keys across sixteen
keys give 4,096 + 3,900 + 15 + 64 = 8,075, so the merge is refused; with 3,825
bytes of keys it is exactly 8,000 and accepted, over lowered caps too. Two keys
already identifying the same live Topic, and `not_found`, never check it.
