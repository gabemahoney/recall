# `topics.yaml`

`topics.yaml` sets the per-owner Topic caps. Every key is optional, and most
installs need no file at all. What a Topic holds and the limits a write is
held to are in [Topic data](../reference/topic-data.md).

## Location

`topics.yaml` sits at the root of the state directory, beside
`connectors.yaml`, `visibility.yaml` and `model_config.yaml`. Under the
supervisor, the state directory is `serve.state_dir` in `supervisor.yaml`, or
recall's default state directory when that key is unset.

An absent file, an empty file, and a file holding only whitespace, comments
or `null` all mean every default. A key the file does not set keeps its
default. The caps come only from this file: never from an environment
variable, a flag, an MCP argument or the calling process.

## Caps and defaults

| Key | Meaning | Default |
|-----|---------|---------|
| `max_topics` | Topics per owner | `100` |
| `max_values` | Values per owner | `25000` |
| `max_storage_bytes` | Storage usage per owner, in bytes | `26214400` |
| `max_value_bytes` | Bytes per value | `4096` |
| `max_key_bytes` | Bytes per key (a display key or an alias) | `256` |

Each value is a positive whole number no larger than
`9223372036854775807` (the largest signed 64-bit integer), written as plain
decimal digits: an optional leading `+`, no leading zero, no quotes, no
underscores, and no hex, octal, float or tag.

## The sum rule

`max_key_bytes + max_value_bytes + 64` must not exceed the 8000-byte
embedding bound, with a key the file does not set counted at its default.
Beside the default `max_key_bytes` of 256, the largest valid
`max_value_bytes` is 7680 (256 + 7,680 + 64 = 8,000); 7681 breaks the rule.

## The embedding bound

With semantic search on, each value is embedded with its Topic's keys.
Writes always enforce an 8,000-byte bound B plus 64 bytes of overhead, the
same for every model and deployment. The caps
can change after a Topic exists, so an add, an alias add or a merge can be
refused within every cap; the refusal changes nothing. The rules, worked
examples and texts are in
[The embedding bound](../reference/topic-data.md#the-embedding-bound),
[The alias-add bound](../reference/topic-data.md#the-alias-add-bound) and
[The merge bound](../reference/topic-data.md#the-merge-bound).

## Topic query deployment rule

The embedder must accept at least B + 64 = **8,064 tokens per input, whole**.
For TEI, set `--max-batch-tokens` and any `--max-input-length` to at least
8,064. The dedicated-mode `--max-batch-tokens 8192` documented here complies.
On a compliant deployment, every valid Topic query of at most 8,000 bytes
fits whole.

Semantic and hybrid Topic queries forbid truncation. A deployment that cannot
accept the query whole refuses it with
`text: too long for the embedding backend; shorten the query`; it never
truncates it. Value embedding also forbids truncation: a value whose embedding
text exceeds the deployment's per-input limit enters the failed state.
Shared mode's `--max-batch-tokens 4096` does not meet this rule: queries over
that limit receive the refusal, and values whose embedding text exceeds 4,096
tokens fail whole. Typical English values are unaffected.

## How Topics share the embedder

With semantic search on, `recall serve` embeds new and pending Topic values
in the background, never during the add. They become searchable by meaning
without caller action.
Values added while no serve runs, or while its embedder is down, wait as
pending and catch up once serve and the embedder are available.

While off, Topic writes and lexical reads continue, but embedding waits for
the explicit [turn-on, supervisor restart and Catch-Up procedure](lexical-only.md#turn-semantic-search-on-or-off).

Ordinary Topic work runs in this order:

1. New and pending values.
2. Re-embedding after key changes.
3. Retries of failed values whose backoff has elapsed.

The [Topic re-embed backlog](upgrade-and-availability.md#during-the-topic-re-embed-phase)
ranks below all of this work. Each Topic-side batch holds at most 32 inputs.
While both wait, one Topic work batch alternates with a message batch;
message work gets at least every other batch. Either side runs alone when the
other has no work. The gate record verifies that a message batch never waits
behind more than one Topic-side batch, so its delay behind Topic work is at
most the time to embed one batch of at most 32 bounded inputs. Topic work
never stalls new-message searchability. Embedding a Topic search's query is
outside this rule.

After a model upgrade completes, values that had a vector or were failed when
the upgrade began are re-embedded with the new model in the Topic re-embed
backlog, whose batches start only when neither message work nor ordinary
Topic work waits, under the same batch limit and interleaving rule. A running
message backfill, or steady message work, therefore lengthens the phase while
keeping the same recorded bound on message delay. How the phase ends, and
search availability and restarts during it, are in the
[upgrade runbook](upgrade-and-availability.md#during-the-topic-re-embed-phase).

Serve logs numeric worker events as
`recall serve: topic embed: class=<class> count=<n>`. Classes are `success`,
`refused_whole`, `malformed`, `unavailable`, `applied`, `discarded`,
`selection_failed`, `write_failed`, `phase_ended`, `phase_superseded` and
`phase_check_failed`. These lines never contain key, alias or value text, or
backend error text.

With semantic search on and a healthy embedder, the declared freshness
targets for a new value are 60 seconds while no message work waits throughout
that window and 120 seconds
otherwise. They apply to values of at most 1 KiB of English text, key size at
most 768 bytes and at most 1,000 values in the freshness backlog. The target
also applies during a message backfill of at least 50,000 pending items, a
model upgrade or a Topic re-embed phase, and with 20,000 values awaiting
re-embedding after key changes. These are declared targets; release
measurements against the real embedder remain pending. Watch `pending` drain
and check `failed` through the
[admin status check](health-checks.md#admin-status-check).

With semantic search on, adding or removing an alias re-embeds every value
of that Topic; a merge re-embeds every value of the merged Topic. Successive changes before
processing coalesce into one embedding per value, and a call that changes no
key causes none. Key-change re-embedding waits until the message upgrade
completes.

### Key-change freshness target

The target is for every nonfailed value to match semantically on the changed
keys, or later keys, within 60 seconds of the call returning if no message
work waits throughout that window, and within 120 seconds otherwise. It
applies with semantic search on, a healthy embedder, no model upgrade or
Topic re-embed phase running, at most 250 new or pending values, and at most 500 values awaiting
re-embedding including this change. Values must be at most 1 KiB of English
text, in Topics with key size at most 768 bytes. This is a declared target
awaiting release measurement. Meanwhile values stay searchable on their
previous keys. Watch admin status's `awaiting re-embedding` drain to 0 using
the [admin status check](health-checks.md#admin-status-check).

## Example file

```yaml
max_topics: 200
max_value_bytes: 2048
```

This file raises `max_topics` to 200 and lowers `max_value_bytes` to 2048;
the other three caps keep their defaults.

## Invalid `topics.yaml`

An invalid file reports one problem: the highest class below that applies,
then the earliest position in the file. In precedence order:

| Class | Problem text |
|-------|--------------|
| The file exists but cannot be read | `file unreadable` |
| Not one YAML document, or a repeated key | `not parsable as YAML` |
| A key not in the table above | `unknown key` |
| A root that is not a mapping, or a value that is not a whole number | `value of the wrong type` |
| A key with no value (`null`, `~`, nothing, or an empty string) | `empty value` |
| A whole number above `9223372036854775807` | `whole number too large` |
| A whole number at or below zero | `not positive` |
| The [sum rule](#the-sum-rule) is broken | `max_key_bytes + max_value_bytes + 64 exceeds the 8000-byte embedding bound` |

The error line is:

```
recall: topics config "<state-dir>/topics.yaml" invalid: <problem> (key <key>, line <n>)
```

The parenthetical names only what applies, and is left out when nothing
does. The key is always one from the table above: an unknown key, and a
repeated key at the root, are reported by line only. The sum rule names no
key; its line is the later of the `max_key_bytes` and `max_value_bytes`
lines the file sets. No value from the file is ever echoed.

A file holding only `max_topics: 0` gives:

```
recall: topics config "<state-dir>/topics.yaml" invalid: not positive (key max_topics, line 1)
```

A file setting `max_key_bytes: 256` on line 1 and `max_value_bytes: 7681` on
line 2 gives:

```
recall: topics config "<state-dir>/topics.yaml" invalid: max_key_bytes + max_value_bytes + 64 exceeds the 8000-byte embedding bound (line 2)
```

With an invalid file:

- `recall serve` refuses to start. It prints the one line on stderr and exits
  1, before it writes anything. Under the supervisor, serve is relaunched
  under the restart backoff until the file is fixed (see
  [Relaunch and adoption](supervisor-operations.md#relaunch-and-adoption)).
- Every `recall topic` command fails the same way: it prints the one line
  on stderr, exits 1 and prints nothing on stdout. It reads the file on
  every call, right after it parses its arguments and before it reads
  anything else (the database included).
- `recall status` and every other command behave exactly as without the
  file; status does not report it.
- The check reads only the file: it never needs the embedder, so serve
  refuses an invalid file even while the embedder is down.

## Changing a cap

Serve reads `topics.yaml` once, at start, and nothing watches it. Edit the
file, then restart serve:

```
recall supervise restart serve
```

The new caps (or, after a deletion, the defaults) take effect at that start.
A `recall topic` command reads the file afresh on each call, so it shows an
edit, or a deletion, on its next invocation without a restart.

## Topic disk footprint

At the default caps, each owner uses about 98 MiB of vectors (25,000 values
with 1,024 four-byte numbers each), up to 25 MiB of text plus the full-text
index, and roughly 150 to 250 MiB overall; 7 owners use about 1 to 1.7 GiB.
These figures assume at most 768 bytes of keys per Topic. Larger key sets
add index space roughly in proportion to key size times value count, up to
roughly 200 MB per owner at the extreme 7,935-byte key size, which requires
very short values. After churn and once clean-up has run, vectors take at
most about 1.5 times their size plus 4 MiB: about 150 MiB of vectors and
about 215 MiB overall per owner at the caps, or about 1.5 GiB for 7 owners,
plus 4 MiB per owner for each earlier model. Vector storage roughly doubles
for a time during a model upgrade, until the background deletion pass after
the Topic re-embed phase has run. Removing values or deleting Topics does
not shrink the database file: freed pages go to SQLite's freelist and later
writes reuse them, so the file stays at its high-water mark; returning that
space to the filesystem requires VACUUM.

SQLite also allows an 8 MiB page cache per pooled database connection,
allocated as needed; this is per connection, not per Topic owner. Include
these caches alongside other SQLite and WASM allocations when sizing process
memory. The [storage design](../architecture/topics-storage.md#10-storage-and-isolation)
explains the vector-work allowance.

## Topic writes and space

Topic writes are atomic and need no setting; their results, retries, input
limits and staging are in
[Topic write results and retries](../reference/topic-overview.md#topic-write-results-and-retries),
[Topic input](../reference/topic-data.md#topic-input) and
[Topic writes](../reference/topic-writes.md). Two bounds matter to an
operator:

- No Topic transaction changes more than 1,000 value, index and vector rows,
  and Topic batch transactions leave at least 150 ms between them, across
  every process that writes Topics. Writes still share SQLite's writer lock,
  including message search's synchronous query-log write.
- A staged write that is killed holds that bot's other Topic writes for
  about 30 seconds after its last renewal of the lease, then they proceed.

**Space is reclaimed after the call returns.** Rows left by larger removes,
deletes, merges and abandoned stages, and the space of replaced vectors
(including re-embedding after key changes and upgrades), are reclaimed by
background clean-up in `recall serve`, in small spaced batches. Clean-up
pauses while a message upgrade runs and continues when it completes. It never
changes a result or a usage figure. A deployment that only runs the one-shot
`recall` commands, with no `recall serve`, never reclaims these rows.

**Reclaiming a retired bot's space.** Admin deletes the bot's Topics one at a
time; there is no bulk delete. Each delete frees that bot's usage at once,
and clean-up reclaims the rows afterwards. Load the admin secret as in
[Admin through the CLI](secrets.md#admin-through-the-cli), then list the
bot's Topics, delete each one through its display key (`list --json` shows
each key exactly), and check the usage:

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
  recall topic owners --principal-env ADMIN_CALLER --state-dir <serve.state_dir>
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
  recall topic list --principal-env ADMIN_CALLER --owner work:U0EXAMPLE01 --state-dir <serve.state_dir>
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
  recall topic delete "Example Person" --principal-env ADMIN_CALLER --owner work:U0EXAMPLE01 --state-dir <serve.state_dir>
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
  recall topic usage --principal-env ADMIN_CALLER --owner work:U0EXAMPLE01 --state-dir <serve.state_dir>
```

Repeat the `delete` for each Topic the `list` shows, and run `list` again
until it returns no rows. A `list` page holds 25 Topics unless `--k` says
otherwise, so a bot with more Topics needs the delete-and-list cycle more
than once. A `delete` reports `state: absent`, including when the Topic is
already missing. The commands are in
[`recall topic delete`](../reference/topic-writes.md#recall-topic-delete).
