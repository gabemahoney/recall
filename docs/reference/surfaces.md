# Surface Reference

Complete caller-facing reference for the two `recall` surfaces: the CLI and the
MCP tools (served over two transports — the stdio bridge and Streamable HTTP).
Both surfaces share one implementation (SR-7.1): query, annotate, and status
execute through one core package; the bindings only parse arguments and render
results.

recall is designed to be used by LLM agents, via a skill: agents call the MCP
tools directly, or invoke the CLI from a skill's shell commands. The REST
endpoints that once existed have been removed; the two surfaces above are the
only ones real clients use.

> **Amendment note.** The original three-surface requirement set (SR-7.x) —
> defined by historical SRD t1.iib.mv and plan b.o7w — is amended to two
> surfaces by idea b.256, which removed the REST surface. b.256 cites the
> b.ext/b.8ym Unix-socket retirement as the same "keep only the surfaces real
> clients use" precedent, and points to SRD t1.256.jq as the forward-looking
> normative statement of the two-surface contract. SRD t1.iib.mv and plan
> b.o7w remain byte-untouched historical records; t1.256.jq governs.

Pagination and cursor semantics are described once in the
[Shared pagination contract](#shared-pagination-contract) section and cross-
referenced from each surface.

---

## CLI (`recall`)

The binary is named `recall`. All subcommands except `recall supervise` accept
a global `--state-dir` flag (or the `RECALL_STATE_DIR` environment variable) to
specify the state directory; `recall supervise` refuses the flag (see
[`recall supervise`](#recall-supervise-cli-only)).

Two environment variables affect query behavior across every surface:

| Variable | Values | Default | Invalid value |
|----------|--------|---------|---------------|
| `RECALL_STATE_DIR` | path | See operator setup guide | — |
| `RECALL_QUERY_LOG` | `on`, `off` (trimmed, case-insensitive) | `on` (unset or empty = enabled) | `RECALL_QUERY_LOG="<raw>": unknown value (want "on" or "off")` — `recall serve` fails at startup; a one-shot `recall query` fails at invocation. |

`RECALL_QUERY_LOG` gates the query log: every executed query (and every
fresh-query refusal, apart from the [connector deployment](#connector-deployments)
refusal) is recorded to the state-dir database, including the query
text. `off` suppresses all capture writes; the query still runs and returns a
schema-identical response (the page-level `request_id` is still minted). What is
recorded, the privacy implication, and how to inspect the log are documented in
the [operator setup guide](../operator/setup.md#11-query-log-recall_query_log).

The same gate governs rejection logging: caller-error rejections on both
surfaces are recorded to the `invocation_log` table under `RECALL_QUERY_LOG`,
and `off` suppresses those rows too. The two surfaces are at parity here:

- **Non-fatality is identical.** A failed or suppressed log write never changes
  the caller-visible outcome — the same error text, exit code, and response
  bytes are returned whether or not the row was written.
- **Row content is identical in shape.** Each row carries a timestamp, the
  surface, the rejection class, the verbatim raw input, and the exact
  caller-facing error text. Tool name is present on MCP rows only.
- **Some classes are single-surface, by design.** `cli_parse` and
  `cli_validation` exist only on the CLI; the missing-intent rejection is an MCP
  handler-validation class only. These are deliberate surface differences under
  the parity rule — each names a gate that has no counterpart on the other
  surface — not gaps.

The `invocation_log` row schema, the closed set of rejection classes, and the
per-surface column semantics are the
[evidence contract in the operator setup guide](../operator/setup.md#the-invocation-log--evidence-contract).

### `recall serve`

```
recall serve [--state-dir <path>] [--mcp-port <port>] [--log-level <level>]
```

Starts the resident process: MCP surface, Slack ingest tail, one cycle loop
per enabled connector instance in `connectors.yaml` (see the
[operator setup guide](../operator/setup.md#3a-connectorsyaml-and-the-jsonl-format)),
and background chunk/embed workers.

| Flag | Default | Notes |
|------|---------|-------|
| `--state-dir` | See operator setup guide | Overrides `RECALL_STATE_DIR` |
| `--mcp-port` | `7318` | TCP port for the MCP Streamable HTTP surface. Bind host is structurally hard-coded to `127.0.0.1`; no flag can move it off-loopback. |
| `--log-level` | `info` | Accepted; structured-logger wiring in a later task. |

`recall serve` is the only subcommand that runs the resident service. Every
other subcommand is one-shot, except two long-lived ones: `recall mcp-stdio`, a
bridge attached to a running `recall serve` (it starts no resident service of
its own), and `recall supervise run`, which runs no service itself but
launches `recall serve` and its two sidecars (the embedder and the chunker)
as children and keeps them running (see
[`recall supervise`](#recall-supervise-cli-only)).

**Startup refusal on connector config.** When `connectors.yaml` is invalid, or
missing while the database holds connector instance data, `recall serve`
refuses to start before it writes anything: it prints one line on stderr and
exits 1. The line names the file and the problem, never a value from the file:

```
recall: connectors config "<state-dir>/connectors.yaml" invalid: unknown key (key instances[0], line 4)
```

The text after `recall: ` is the config-problem text of
[Connector deployments](#connector-deployments).

**Restart rule.** An edit to `connectors.yaml` reaches `recall serve` only
after serve is restarted; one-shot CLI commands apply it on their next
invocation. Serve reads the file once, at start, and keeps the deployment it
resolved then until it stops.

---

### `recall mcp-stdio`

```
recall mcp-stdio [--mcp-port <port>] [--state-dir <path>]
```

Bridge a stdio MCP client to a running `recall serve` MCP surface. The bridge
attaches to the resident process at `127.0.0.1:<--mcp-port>` and re-serves that
MCP session over its own stdin/stdout, so a standard stdio MCP client drives the
same three tools against live resident state. The tool set is mirrored verbatim
from the resident process at attach time; the bridge carries no tool logic of
its own.

| Flag | Default | Notes |
|------|---------|-------|
| `--mcp-port` | `7318` | Port of the running `recall serve` MCP surface to attach to (same default and loopback bind as the [`recall serve`](#recall-serve) `--mcp-port` row). Must equal the port `recall serve` was given explicitly: there is no ephemeral-port discovery and no port file. |
| `--state-dir` | See operator setup guide | Global flag (or `RECALL_STATE_DIR`). Selects the shared state directory the resident process serves; the bridge does not open the state directory itself. |

**Fixed matching-port requirement.** `--mcp-port` must equal the explicit
`--mcp-port` the running `recall serve` was started with. There is no ephemeral
port support and no port file: an ephemeral serve port cannot be discovered, so
both commands must be given the same explicit port.

**Failure behaviors:**

- **Resident process not running.** The bridge dials loopback before serving
  anything on stdout. If no resident process answers at `127.0.0.1:<--mcp-port>`,
  it prints a clear actionable error to stderr naming that dial target, exits
  non-zero, and writes nothing MCP-shaped to stdout. Connection establishment is
  bounded (a squatter that accepts TCP but never answers HTTP is cut off after a
  10s connect deadline).
- **Mid-session upstream loss.** If the resident MCP session is lost while the
  bridge is serving, the SDK's bounded retry budget is applied; once that budget
  is spent the stdio MCP session closes (the attached client observes
  session-closed) and the bridge exits non-zero. No reconnection loop is layered
  on top of the SDK's.

**Attach example.** Configure the bridge as an MCP client `command` entry so the
client launches it on demand:

```json
{
  "mcpServers": {
    "recall": {
      "command": "recall",
      "args": ["mcp-stdio", "--mcp-port", "7318"]
    }
  }
}
```

The referenced `recall serve` must already be running with a matching explicit
`--mcp-port`.

---

### `recall query`

```
recall query [text] [--mode <mode>] [filter flags] [--half-life-days <n>]
             [--intent <question>] [--k <n>] [--max-total <n>]
             [--cursor <token>] [--json] [--state-dir <path>]
```

Browse or search items. With no text (and no `--mode`), returns items newest-
first (browse). With text, defaults to semantic mode. In a
[connector deployment](#connector-deployments), every query is refused.

**No text = browse = newest-first truncation at `k`.** Browse returns only the
newest `--k` matches and does not rank, so on-topic evidence older than the
newest `k` is silently omitted. Add query text to rank over the full history:
ranked modes are filter-first — `--author` (and every other filter) narrows the
candidate set *before* ranking (with one `--after`/`--before` exception for
chunk envelopes, see [Filters on chunk envelopes](#filters-on-chunk-envelopes)),
and ranking then spans that filtered population's entire history, with no
recency window (recency decay is opt-in via `--half-life-days`). Match the mode to the question rather than defaulting to
one: exact-token or identifier lookups (error codes, literal strings) want
`--mode lexical` with the token alone — extra query words dilute the match, and
hybrid's semantic leg buries the literal hit under near-topic items;
enumeration questions ("every mention of X") want `--mode lexical` with the
term itself and no scope filter the question didn't name, because filters
exclude silently; topical or persona questions ("what does X talk about",
"describe X") want query text with `--mode hybrid`, whose lexical leg catches
must-match terms while the semantic leg catches paraphrase; "most recent N"
questions want bare browse — ranked order is relevance, not recency. Browse
responses carry a [`total_matching`](#browse-total_matching) count so a caller
can see the magnitude of what the newest-`k` window omitted.

#### Positional argument

| Argument | Notes |
|----------|-------|
| `[text]` | Optional. Empty or whitespace-only is browse. Mutually exclusive with `--cursor`. |

#### Retrieval mode

| Flag | Values | Default |
|------|--------|---------|
| `--mode` | `browse`, `lexical`, `semantic`, `hybrid` | `semantic` when text is present; `browse` when text is absent |

Mode is ignored when `text` is empty.

- **browse** — items newest-first by timestamp; no model call.
- **lexical** — FTS5 / BM25 ranked over the filtered population.
- **semantic** — KNN over the embedding index (requires TEI sidecar).
- **hybrid** — reciprocal-rank fusion of the semantic and lexical legs.

Items not yet embedded are absent from the semantic leg until embedded;
`hybrid` can still return them via its lexical leg.

#### Filter flags

All filter flags are conjunctive (AND). All are mutually exclusive with
`--cursor`.

| Flag | Notes |
|------|-------|
| `--source <s>` | Restrict to items from this source (e.g. `slack`). |
| `--scope <s>` | Restrict to items in this scope (e.g. a Slack channel ID). |
| `--after <RFC3339>` | Items at or after this timestamp (inclusive). |
| `--before <RFC3339>` | Items at or before this timestamp (inclusive). |
| `--author <s>` | Restrict to items from this author. |
| `--filter <key>[=<value>]` | Metadata-or-annotation predicate. **Repeatable.** |

`--filter` grammar (SR-5.2):

- `--filter urgent` — bare key: matches any item where the key `urgent` is
  present in either ingest-time metadata or annotations, with any value.
- `--filter urgent=high` — key/value: strict equality (the one exception is
  the `mentions` key, see [Connector metadata keys](#connector-metadata-keys)).
- `--filter urgent=` — strict empty-string equality (narrow subset of bare).

Keys may come from either ingest-time metadata (author, channel name, etc.) or
from caller-attached annotations. Both are evaluated through one shared filter
path.

##### Connector metadata keys

Items stored by a connector instance carry these source-neutral metadata keys,
written once when the item is stored. This is the canonical list; the MCP
`filters` parameter matches the same keys.

| Key | Meaning |
|-----|---------|
| `conversation_name` | The conversation's name when the item was stored. Absent when the name was unknown. |
| `conversation_kind` | The conversation's kind: `public_channel`, `private_channel`, `dm` or `group_dm`. Present on every connector item. |
| `thread_key` | The native message ID of the thread's root (a root carries its own ID). Absent when the message is neither a reply nor a root. |
| `mentions` | The poster IDs the message mentions, such as `work:U0EXAMPLE01`. Absent when it mentions nobody. |
| `author_name` | The author's name when the item was stored, trimmed and NFC-normalized. Absent when the connector gave none. |

- `--filter mentions=work:U0EXAMPLE01` matches an item when any of its
  mentioned poster IDs equals the value. `mentions` is the only key matched
  element by element. Every other key keeps strict equality, and a list value
  under any other key matches only its formatted form.
- An absent value is omitted, never written as an empty string or empty list,
  so the bare key `--filter thread_key` selects threaded connector messages
  and `--filter conversation_kind` selects connector items (plus any item
  annotated with a key of the same name).
- Items from the legacy Slack ingest keep their existing metadata (`channel`,
  `author_user_id`, `permalink`, `subtype`, `thread_ts`) and carry none of
  these keys.

##### Filters on chunk envelopes

A chunk envelope groups adjacent messages, which can differ in author,
timestamp, metadata and annotations. Filters are checked against each message
on its own, never against the chunk as a whole (SR-5.2 admission rule):

- A chunk is returned only if at least one of its messages passes **every**
  active filter on its own: `--source`, `--scope`, `--after`, `--before`,
  `--author`, and every `--filter` pair. One message by `--author X` plus a
  different message carrying `--filter urgent` does not qualify the chunk.
- `matched_constituents` lists only the passing messages. The chunk's other
  messages still appear in `constituents` and `text` as context, even when they
  are by another author, fall outside the `--after`/`--before` window, or fail
  a `--filter` pair.
- A chunk in which no single message passes every filter is not returned. This
  includes a chunk whose time span overlaps the `--after`/`--before` window
  when none of its messages falls inside it.

On a lexical chunk hit (lexical mode, or hybrid's lexical leg), a passing
message must also be one of the chunk's token-matching messages, unless the
fallback applies because no message contains a query token (see
[`matched_constituents` semantics](#result-envelope-shape)). Under the
fallback every message is a candidate, so any passing message qualifies the
chunk. A lexical chunk hit is therefore dropped from the lexical leg when some
of its messages contain a query token but none of those pass every filter. In
hybrid mode, the semantic leg can still return that chunk. A chunk envelope
has no `author` field. To see which messages satisfied `--author`, read
`matched_constituents`.

Chunks that match directly on their own text or embedding are also filtered
before ranking. With `--author` or any `--filter` pair active, only chunks
with at least one passing message are ranked, so the `--max-total` depth is
spent on chunks that are returned. The exception is `--after`/`--before`
without `--author` or a `--filter` pair. The time window then narrows these
chunks by their time span before ranking, and each message is checked after
ranking. A chunk that straddles an `--after` or `--before` bound can take a
depth slot and then be dropped by that check. So a query filtered only by
time can return fewer of these chunks than the `--max-total` depth allows.
Chunks that lie wholly inside the window are not affected, and neither are
matches on individual messages.

#### Recency bias

| Flag | Default | Notes |
|------|---------|-------|
| `--half-life-days <n>` | Disabled (0) | Positive finite number; fractional values accepted (e.g. `0.5` for a 12-hour half-life). |

When set, each result's score is multiplied by `2^(−age / half_life_days)`
where age is measured from the query's frozen reference time (captured in the
cursor at page 1).

Validation errors: zero, negative, `NaN`, `+Inf`, and `-Inf` are all rejected
with a named error. Non-numeric input is caught by the flag parser.

Silent no-ops (SR-5.3): `--half-life-days` is silently ignored when `--after`
or `--before` is supplied, or when the query has no text payload.

Per-source suggested half-lives may be documented elsewhere as advisory-only;
they are never auto-applied.

#### Intent

| Flag | Default | Notes |
|------|---------|-------|
| `--intent <question>` | Absent | Optional. The natural-language question behind the query. |

`--intent` records the underlying natural-language question the query serves. It
is diagnostics-only: the value is whitespace-trimmed and stored in
`query_log.intent`, and has no effect on ranking, filtering, or the returned
page. An empty or whitespace-only value is treated as absent and stored as SQL
NULL. `--intent` is a fresh-query flag: it is mutually exclusive with `--cursor`
and, when supplied alongside `--cursor`, is named in the offender list of the
cursor-exclusivity error (see [Cursor exclusivity](#cursor-exclusivity)).

Requiredness differs by surface: `--intent` is **optional** on the CLI, but
**required on fresh MCP `recall_query` calls** (see
[`recall_query`](#recall_query)). This deliberate parity deviation is recorded
in the [engineering best practices Surface parity
section](../architecture/engineering-best-practices.md#surface-parity).

#### Pagination

| Flag | Default | Max | Notes |
|------|---------|-----|-------|
| `--k <n>` | `25` | `1000` | Page size. Non-positive or > 1000 is rejected. |
| `--max-total <n>` | `100` | — | Cumulative cap across the cursor chain. Non-positive is rejected. |
| `--cursor <token>` | — | — | Resume token from a prior page. Exclusive with all fresh-query flags and positional text. |

See the [Shared pagination contract](#shared-pagination-contract) for cursor
semantics, conflict rules, and the has-more / final-page contract.

#### Output

| Flag | Notes |
|------|-------|
| `--json` | Emit results as JSON instead of a human table. Allowed alongside `--cursor`. |

Human table: one row per result envelope, with source, scope, matched text, and
score. On a browse response the table is followed by a trailer line —
`--- showing newest N of TOTAL matching (browse is newest-first; add query text
to rank over the full history)` — surfacing the [`total_matching`](#browse-total_matching)
magnitude; the trailer is absent on ranked responses. JSON: the shared
`*core.Page` struct — `{results, has_more, more_beyond_budget, cursor?, total_matching?, request_id?}` —
byte-identical to the MCP responses.

`request_id` is a page-level field (not a per-result field): an RFC 4122 v4
UUID minted when a fresh query runs and echoed unchanged on every continuation
page of that cursor chain. It follows the absent-not-empty rule — the key is
present holding the id whenever the chain has one, and omitted entirely (absent
key, never an empty string) on a continuation from a pre-feature cursor that
carries no id. The final page still carries it; absence signals "no id", never
"final page". This is the canonical statement of the field's semantics; the MCP
section references it. In the human table `request_id` renders as a
footer line — `--- request_id: <uuid>` — printed last in the trailer block
(after any pagination marker), and omitted when the id is empty.

##### Query-refusal request id

When a query is refused (`503`, query path unavailable), each surface carries
the page-level `request_id` alongside the byte-identical refusal reason, placed
per the surface's shape:

- **CLI** — the reason on stderr, plus the id on a separate stderr line
  `request_id: <uuid>`.
- **MCP** — a newline-separated `request_id: <uuid>` line appended after the
  reason text in the same `TextContent` (not a second content block).

On every surface the id is omitted entirely when it is empty, leaving the
refusal payload byte-identical to the pre-id shape. Refusal reason strings and
the availability failure matrix are canonical in
[docs/operator/upgrade-and-availability.md](../operator/upgrade-and-availability.md).

#### Result envelope shape

Query results may be **singleton item envelopes** (one constituent) or **chunk
envelopes** (two or more constituents). Chunk envelopes are returned when a
chunk of adjacent messages matched the query directly (via FTS on chunk text or
KNN on chunk embeddings). Example JSON result array element for each type:

Singleton (fields `source`, `text`, `timestamp`, `scope`, `author`,
`mode`, and `topic_summary` are present on the wire but elided here for
brevity; only the fields that differ between singleton and chunk envelopes
are shown in full):

```json
{
  "score": -0.42,
  "mode": "lexical",
  "source": "slack",
  "text": "...",
  "timestamp": "2026-03-15T10:22:00Z",
  "constituents": [
    {"item_id": 17, "source_ref": "https://acme.slack.com/archives/C0123/p..."}
  ],
  "matched_constituents": [
    {"item_id": 17, "source_ref": "https://acme.slack.com/archives/C0123/p..."}
  ]
}
```

Chunk envelope (three-item chunk; FTS lexical hit — only one constituent
contained the query tokens). The `timestamp_range` field is present on
every chunk envelope and absent on singletons; it is the wire-visible
discriminator between the two envelope types:

```json
{
  "score": -1.23,
  "mode": "lexical",
  "source": "slack",
  "text": "...",
  "timestamp": "2026-03-15T10:24:00Z",
  "timestamp_range": {
    "start": "2026-03-15T10:22:00Z",
    "end":   "2026-03-15T10:24:00Z"
  },
  "constituents": [
    {"item_id": 10, "source_ref": "https://acme.slack.com/archives/C0123/p..."},
    {"item_id": 11, "source_ref": "https://acme.slack.com/archives/C0123/p..."},
    {"item_id": 12, "source_ref": "https://acme.slack.com/archives/C0123/p..."}
  ],
  "matched_constituents": [
    {"item_id": 11, "source_ref": "https://acme.slack.com/archives/C0123/p..."}
  ]
}
```

**`matched_constituents` semantics:**

- **FTS (lexical/hybrid lexical leg) chunk hit** — only the constituent items
  whose own text contains at least one of the query tokens (case-insensitive)
  are listed. Callers that count hits should iterate `matched_constituents`, not
  `constituents`, to avoid overcounting on exact-token queries. Note that the
  chunk FTS leg uses OR-token matching (a chunk surfaced by *any* query token
  qualifies), which is deliberately recall-oriented — a chunk containing only
  the token "deploy" will surface for the query "deploy failure" even if no
  item-level hit exists. Precision is protected by `matched_constituents`, which
  lists only the constituents whose text actually matched; the item FTS leg
  retains its existing (stricter) match semantics and is unaffected.
- **KNN (semantic/hybrid semantic leg) chunk hit** — all constituents are
  listed, because the chunk embedding represents the whole chunk's semantic
  meaning.
- **Singleton item envelopes** — `matched_constituents` equals `constituents`
  (one entry).

A fallback applies: if token matching finds no matching constituent text (e.g.
match occurred in normalized chunk text only), all constituents are included as
a conservative fallback.

When any filter is active, each of the chunk lists above, including the
fallback, is narrowed to the constituents that pass every filter on their own.
A chunk left with none is dropped from that leg. See
[Filters on chunk envelopes](#filters-on-chunk-envelopes), which also covers
what hybrid mode returns in that case.

#### Score field convention

Every result envelope carries a `score` field. Its meaning and range differ by
retrieval mode:

| Mode | Score meaning | Range | Notes |
|------|--------------|-------|-------|
| `browse` | Always `0` | exactly `0` | Browse is timestamp-ordered; no ranking signal. |
| `lexical` | BM25 relevance, negated (`−bm25(...)`) | `(-∞, 0]` | Higher (less negative) is more relevant. Value is `0` only at the exact BM25 zero boundary. |
| `semantic` | Negated cosine distance (`−distance`) | `(-∞, 0]` | Higher (less negative) is more similar. A query that returns `"score": -0.70` is more relevant than one returning `"score": -1.20`. |
| `hybrid` | Reciprocal-rank fusion (RRF) score | `(0, 2/61 ≈ 0.033]` | Sum of `1 / (60 + rank)` over the legs where the item appears. Higher is better. Maximum is reached when an item ranks first in both legs simultaneously (`1/61 + 1/61`); in practice most items appear in only one leg, so scores cluster well below the maximum. |

**Why semantic scores are negative:** vec0's KNN distance is lower-is-better.
`recall` negates it (`score = −distance`) to produce a consistent higher-is-better
ordering across all modes. The practical result: semantic scores are always `≤ 0`,
with `0` representing a perfect-match distance of zero and large negative values
representing dissimilar items.

When `--half-life-days` recency bias is active, scores for `lexical`, `semantic`,
and `hybrid` results are multiplied by `2^(−age / half_life_days)` before the
final ranking sort. Browse is excluded: it returns early before the decay stage
runs (no text payload means no score to re-weight), so its scores are always
exactly `0` regardless of `--half-life-days`. The result is still sorted
score-descending (higher-is-better) across the ranked modes.

---

### `recall annotate`

```
recall annotate [item-id | --source <s> --external-id <e>]
                --tag <t> [--tag <t> ...]
                --set <k>=<v> [--set <k>=<v> ...]
                [--json] [--state-dir <path>]
```

Attach tags and key/value entries to an existing item. At least one `--tag`
or `--set` is required. In a [connector deployment](#connector-deployments),
every annotate is refused.

#### Item reference (mutually exclusive forms)

| Form | Notes |
|------|-------|
| `[item-id]` positional | Internal item ID (positive integer). |
| `--source <s> --external-id <e>` | Source + external-ID pair. Both must be supplied together. |

The two forms are mutually exclusive; mixing them or supplying neither is a
validation error.

#### Annotation flags

| Flag | Notes |
|------|-------|
| `--tag <t>` | Bare tag. **Repeatable.** |
| `--set <k>=<v>` | Key/value entry. **Repeatable.** Split on the first `=`; value may contain `=`. Empty key is an error. |

Annotations are additive and idempotent. Re-attaching an identical tag or
`(key, value)` pair is a no-op reported in the result. Multi-valued keys are
supported: attaching the same key with a different value accumulates a second
row.

No remove operation exists on any surface (SR-1.6).

Tags become filterable immediately via `--filter <tagname>` (bare-key
predicate). No GPU work is involved; the index update is synchronous.

#### Output

| Flag | Notes |
|------|-------|
| `--json` | Emit the `AnnotateResult` as JSON. |

---

### `recall status`

```
recall status [--json] [--state-dir <path>]
```

Report SR-8 availability of the query and ingest paths. Exits 0 whatever
the paths' states; a down path is data, not an error. Status never refuses: it
keeps working in a [connector deployment](#connector-deployments) and under a
connector config problem, and reports both
([Connector deployment status](#connector-deployment-status)).

Output (table mode):

```
PATH    STATE            REASON
query   operational      -
ingest  not_operational  ingest tail unavailable
upgrade: re-embedded 42 of 1000
```

The upgrade progress line is present only when an upgrade is in progress.

| Flag | Notes |
|------|-------|
| `--json` | Emit the `availability.Status` struct as JSON. |

JSON shape:

```json
{
  "query":  {"state": "operational"},
  "ingest": {"state": "not_operational", "reason": "ingest tail unavailable"},
  "upgrade": {"in_progress": true, "done": 42, "total": 1000}
}
```

The `upgrade` field is omitted when no upgrade is in progress.

A one-shot `recall status` invocation has no live Slack tail, so where the
tail signal applies the ingest path reports `not_operational` /
`ingest tail unavailable` when run standalone. `recall serve`'s own status
surface reflects live tail signals. The tail signal does not apply when at
least one connector instance is configured (enabled or not) and the legacy
Slack tail is [not configured](../operator/upgrade-and-availability.md#when-the-legacy-slack-tail-is-configured).

#### Connector deployment status

In a [connector deployment](#connector-deployments), or when `connectors.yaml`
has a config problem, status adds up to three elements. In open mode none of
them appears and the output is exactly as described above. They carry no
conversation, poster or member identity, so every caller sees the same.

- **Mode.** `enforced` in a connector deployment; `undetermined` under a
  config problem. Table: a `mode: <mode>` line after the path rows and any
  upgrade line.
- **Config problem.** Only under a config problem: the file, the kind of
  problem and where it is, never a value from the file. Table: a
  `config problem: <message>` line after the mode line.
- **Connector health.** One entry per enabled instance, sorted by name: its
  state, the line of a `malformed_source` state and its last successful
  cycle. Present only in a connector deployment with at least one enabled
  instance; omitted under a config problem and when the health cannot be
  read. Table: a `CONNECTOR` table after the mode line and before the
  supervisor block, with `-` for an absent value.

In a connector deployment the ingest path is also `not_operational` when an
enabled instance is in `auth` error, when it has had no successful cycle
within 5 minutes, or when the health cannot be read; a backfilling instance
with a recent successful cycle is healthy. The exact texts are in
[Reason strings](../operator/upgrade-and-availability.md#reason-strings).

Table mode, for instance `work` stopped at a malformed line 8 for more than 5
minutes, with no Slack tail [configured](../operator/upgrade-and-availability.md#when-the-legacy-slack-tail-is-configured):

```
PATH    STATE            REASON
query   operational      -
ingest  not_operational  connector instance "work": no successful cycle within 5 minutes (state malformed_source)
mode: enforced
CONNECTOR  STATE             LINE  LAST_SUCCESSFUL_CYCLE
work       malformed_source  8     2026-10-05T20:25:01Z
```

The same status in JSON:

```json
{
  "query": {
    "state": "operational"
  },
  "ingest": {
    "state": "not_operational",
    "reason": "connector instance \"work\": no successful cycle within 5 minutes (state malformed_source)"
  },
  "mode": "enforced",
  "connectors": [
    {
      "name": "work",
      "state": "malformed_source",
      "line": 8,
      "last_successful_cycle_at": "2026-10-05T20:25:01Z"
    }
  ]
}
```

Under a config problem (here an instance named `slack`, which is reserved),
the table adds:

```
mode: undetermined
config problem: connectors config "<state-dir>/connectors.yaml" invalid: reserved instance name (key instances[0].name, line 2)
```

and the JSON excerpt:

```json
"mode": "undetermined",
"config_problem": {
  "file": "<state-dir>/connectors.yaml",
  "problem": "reserved_name",
  "key": "instances[0].name",
  "line": 2,
  "message": "connectors config \"<state-dir>/connectors.yaml\" invalid: reserved instance name (key instances[0].name, line 2)"
}
```

| Field | Meaning |
|-------|---------|
| `mode` | `enforced` or `undetermined`. Absent in open mode. `recall_status` reports the deployment `recall serve` resolved at start, so only the CLI reports `undetermined`. |
| `config_problem` | Present only under a config problem. |
| `config_problem.file` | Path of `connectors.yaml`. |
| `config_problem.problem` | The problem's stable code (table below). |
| `config_problem.key` | The schema key the problem is at, such as `cycle_interval` or `instances[0].name` (0-based entry index), or `instances[0]` for an unknown key inside an entry. Absent when no key applies. |
| `config_problem.line` | 1-based line in the file. Absent when none applies or is known. |
| `config_problem.instance` | Name-permanence problems only: the instance that holds data but has no entry. The name comes from the database, not the file. |
| `config_problem.message` | The one-line problem text: the same text `recall serve`'s startup refusal and the query and annotate refusals show. |
| `connectors` | Present only in a connector deployment with an enabled instance whose health could be read. The last key. |
| `connectors[].name` | The instance name. |
| `connectors[].state` | `ok`, `backfilling`, or an error class: `auth`, `rate_limited`, `conversation_unavailable`, `source_unavailable`, `malformed_source` or `internal`. Absent until the instance's first cycle finishes. |
| `connectors[].line` | For `malformed_source` only: the 1-based line of the bad record. |
| `connectors[].last_successful_cycle_at` | End of the last successful cycle, UTC, to the second. Absent when no cycle has succeeded. |

| `problem` code | Problem text in `message` |
|----------------|---------------------------|
| `file_unreadable` | `file unreadable` |
| `unparsable` | `not parsable as YAML` |
| `unknown_key` | `unknown key` |
| `wrong_type` | `value of the wrong type` |
| `empty_value` | `empty value` |
| `required_key_missing` | `required key missing or empty` |
| `unknown_kind` | `unknown instance kind` |
| `path_not_absolute` | `path not absolute` |
| `malformed_name` | `malformed instance name` |
| `reserved_name` | `reserved instance name` |
| `duplicate_name` | `duplicate instance name` |
| `malformed_duration` | `malformed duration` |
| `non_positive_duration` | `duration not positive` |
| `cycle_below_minimum` | `cycle_interval below 1s` |
| `budget_not_below_cycle` | `backfill_budget not less than cycle_interval` |
| `cycle_not_below_membership_max_age` | `cycle_interval not less than the 15m membership_max_age` |
| `missing_with_instance_data` | `file missing while the database holds instance data` |
| `instance_omitted` | `no entry for an instance that holds instance data` |

A file with several problems reports one. The schema is in the
[operator setup guide](../operator/setup.md#3a-connectorsyaml-and-the-jsonl-format).

#### Supervisor block

When a [supervisor](#recall-supervise-cli-only) has written its state to the
queried state directory (`supervisor/state.json`), status adds a supervisor
block. When it has not, the block is absent and the output is exactly the
output described above, in both modes. One-shot `recall status` reads the
block straight from the state directory, so it shows the block even when
`recall serve` is down.

Table mode prints the block after everything else: a verdict line, then one
row per child when children are recorded. For example, with serve exited and
waiting to be relaunched:

```
PATH    STATE            REASON
query   operational      -
ingest  not_operational  ingest tail unavailable
supervisor: running, last heartbeat 2026-10-03T12:00:00Z
CHILD  STATE    RESTARTS_LAST_HOUR  LAST_EXIT                              DETAIL
serve  backoff  3                   exit status 1 at 2026-10-03T11:59:55Z  backoff 8s, next attempt at 2026-10-03T12:00:03Z
```

- The verdict line is `supervisor: <heartbeat>`, followed by
  `, last heartbeat <time>` when a beat is recorded and `, stopped at <time>`
  when a clean stop is recorded. An `unreadable` block prints only
  `supervisor: unreadable`.
- `LAST_EXIT` is the recorded exit description followed by ` at <time>`, or
  `-` when the child has not exited.
- `DETAIL` joins with `; `, in this order, the child's reason, serve's
  degraded start (`started degraded, not ready: <sidecar>[, <sidecar>]`),
  the embedder's device (`device <uuid> (GPU <i>[, MIG device <j>])`, the
  MIG part only for a MIG device) and its pending relaunch
  (`backoff <delay>, next attempt at <time>`); `-` when it has none of
  them.
- Times are RFC 3339 in the zone the supervisor recorded them in. The table
  prints whole seconds; the JSON carries each time at its full recorded
  precision (the supervisor records sub-second times), e.g.
  `2026-10-03T12:00:00.123456789Z`.

JSON shape (`--json`) for the same status:

```json
{
  "query": {
    "state": "operational"
  },
  "ingest": {
    "state": "not_operational",
    "reason": "ingest tail unavailable"
  },
  "supervisor": {
    "heartbeat": "running",
    "last_heartbeat_at": "2026-10-03T12:00:00Z",
    "children": [
      {
        "name": "serve",
        "state": "backoff",
        "restarts_last_hour": 3,
        "last_exit": {
          "at": "2026-10-03T11:59:55Z",
          "code": 1,
          "description": "exit status 1"
        },
        "backoff": {
          "delay": "8s",
          "next_attempt": "2026-10-03T12:00:03Z"
        }
      }
    ]
  }
}
```

With every child recorded, rows are sorted by name. For example, with the
embedder's port held by another program and serve launched without it:

```
supervisor: running, last heartbeat 2026-10-03T12:00:00Z
CHILD     STATE          RESTARTS_LAST_HOUR  LAST_EXIT  DETAIL
chunker   running        0                   -          -
embedder  port_conflict  0                   -          port 8080 is held by a process this supervisor did not start; backoff 8s, next attempt at 2026-10-03T12:00:03Z
serve     running        0                   -          started degraded, not ready: embedder
```

The same children in JSON:

```json
"children": [
  {
    "name": "chunker",
    "state": "running",
    "restarts_last_hour": 0
  },
  {
    "name": "embedder",
    "state": "port_conflict",
    "reason": "port 8080 is held by a process this supervisor did not start",
    "restarts_last_hour": 0,
    "backoff": {
      "delay": "8s",
      "next_attempt": "2026-10-03T12:00:03Z"
    }
  },
  {
    "name": "serve",
    "state": "running",
    "restarts_last_hour": 0,
    "started_degraded": true,
    "missing_sidecars": ["embedder"]
  }
]
```

With every child running and the embedder launched on the first MIG device
of GPU 0:

```
supervisor: running, last heartbeat 2026-10-03T12:00:00Z
CHILD     STATE    RESTARTS_LAST_HOUR  LAST_EXIT  DETAIL
chunker   running  0                   -          -
embedder  running  0                   -          device MIG-<uuid> (GPU 0, MIG device 0)
serve     running  0                   -          -
```

The embedder's entry in JSON:

```json
{
  "name": "embedder",
  "state": "running",
  "restarts_last_hour": 0,
  "device": {
    "uuid": "MIG-<uuid>",
    "gpu_index": 0,
    "mig_device_index": 0
  }
}
```

An unreadable state carries the verdict alone:

```json
"supervisor": {
  "heartbeat": "unreadable"
}
```

| Field | Meaning |
|-------|---------|
| `heartbeat` | The supervisor's liveness verdict, taken when status runs. `running`: no clean stop is recorded and the last beat is no older than the staleness recorded with it (`heartbeat_staleness`). `not_running`: the supervisor recorded a clean stop, the state records no beat, or its last beat is older than that staleness (a supervisor that died without stopping). `unreadable`: a state file exists but is corrupt, unreadable, of another schema version, or its read timed out or faulted; liveness is unknown. |
| `last_heartbeat_at` | Time of the last recorded beat. Absent when `unreadable` or no beat is recorded. |
| `stopped_at` | Time the supervisor recorded a clean stop. Absent unless one is recorded. |
| `children` | One entry per supervised child, sorted by `name`. Absent when `unreadable` or no child is recorded. |
| `children[].name` | The child's name: `serve`, `embedder` or `chunker`. |
| `children[].state` | `waiting` (launched or adopted, not yet ready), `running` (ready), `backoff` (exited, relaunch pending), `not_started` (not launched; see `reason`), `stopped` (stopped on purpose; not relaunched until the next start or restart), or `port_conflict` (a sidecar whose port a process the supervisor did not start holds; the sidecar is not launched and the holder is never signalled; never serve). |
| `children[].reason` | Why the child is in its state. For `not_started`: `supervisor starting`, `launch failed`, `waiting for the sidecars to become ready` (serve held until both sidecars are ready or `readiness_bound` expires), or, for the embedder when no device can be used (see [device selection](../architecture/supervisor.md#16-sidecar-children)), `embedder.device is not listed by nvidia-smi -L`, `nvidia-smi -L lists no GPU or MIG device`, `nvidia-smi -L could not be run` or `nvidia-smi -L output is not in the recognised format`. For `port_conflict`: `port <n> is held by a process this supervisor did not start`. Omitted when empty. |
| `children[].restarts_last_hour` | Relaunches in the trailing hour, as counted by the supervisor. Always present. |
| `children[].last_exit` | How the child's last process ended: `at`, then `code` (exit code) or `signal` (signal name), and `description`. Neither `code` nor `signal` is set when the exit status is unknown (an adopted child). Absent when the child has not exited. |
| `children[].backoff` | The pending relaunch while the child is in `backoff`, or the next launch attempt while a sidecar launch is held back (`port_conflict`, or `not_started` with a hold-back reason): `delay` (Go duration string) and `next_attempt`. Absent otherwise. |
| `children[].started_degraded` | serve only: `true` when serve's current process was launched before both sidecars were ready (`readiness_bound` expired first, or serve was relaunched while a sidecar was down). Absent otherwise. |
| `children[].missing_sidecars` | serve only: the sidecars not ready at that launch, in start order (`embedder`, `chunker`). Absent unless `started_degraded`. |
| `children[].device` | embedder only: the device its current process was launched on, chosen from `nvidia-smi -L` at that launch. `uuid` is the device's UUID as listed (`GPU-<uuid>` or `MIG-<uuid>`), `gpu_index` the index of its GPU, and `mig_device_index` the MIG device's index on that GPU, present only for a MIG device. Absent while no embedder process is recorded (not yet launched, held back, in `backoff` or `stopped`); kept when the process is adopted. |

Apart from the verdict, every field is copied from the recorded state; status
computes no ages or counts. The block never changes the `query` and `ingest`
states, and status still exits 0 whatever the supervisor state is.

---

### `recall ingest slack forget` (CLI-only, destructive)

```
recall ingest slack forget <channel-id> [--state-dir <path>]
```

Retroactively remove all items ingested from a Slack channel. Runs
synchronously; exits only after the full delete cascade (FTS, embeddings,
annotations) completes. Exits non-zero when the channel yields zero items.

**Rationale for CLI-only surface:** `recall serve` and any agent process it
hosts share the same Unix user. Exposing this destructive operation on MCP
would allow an agent to trigger it accidentally. No authentication model
exists in v1 to close that risk.

This command is intended for use after adding a channel to the disallow list;
it resets the channel's backfill high-water mark so a subsequent re-add
re-ingests from origin.

---

### `recall supervise` (CLI-only)

```
recall supervise run
recall supervise stop
recall supervise restart <child>
```

Operator commands for recall's supervisor, which keeps `recall serve` and
its two sidecars, the embedder and the chunker, running. `run` supervises in
the foreground until stopped; `stop` stops the supervisor and every process
it started and keeps them stopped until the next start; `restart <child>`
stops one supervised child and launches it again at once, leaving the others
running. Accepted child names: `serve`, `embedder`, `chunker`. Launch
parameters come from `supervisor.yaml`, not from flags. Start order, the
readiness bound, port conflicts, the children's environments and logs are in
the
[operator setup guide's Supervisor section](../operator/setup.md#supervisor).

**Rationale for CLI-only surface:** the supervisor manages the processes that
serve MCP, so it cannot itself be an MCP tool, and it is an operator command,
not an agent capability.

Exit behaviour:

| Invocation | Outcome | Exit |
|------------|---------|------|
| `recall supervise` | Prints the group's help | 0 |
| `run`, stopped by `stop`, `SIGTERM` or `SIGINT` | Stops every child, serve first; no output | 0 |
| `run`, `supervisor.yaml` missing or invalid | The config refusal line alone on stderr (see the [setup guide](../operator/setup.md#refusal)); starts nothing | 1 |
| `run`, another supervisor running | `recall: supervise run: another recall supervisor is already running; nothing started` | 1 |
| `run`, stop marker set | The stop-marker refusal naming the marker's path (text in the [setup guide](../operator/setup.md#control-directory-and-stop-marker)); starts nothing | 1 |
| `stop` | stdout: `supervisor (pid <n>) stopped` or `no supervisor was running`; one line per child it stopped itself (children left by a supervisor that died, stopped serve first, then the chunker, then the embedder); then `stop marker set; nothing is relaunched until the next start` | 0 |
| `stop`, the supervisor or a child could not be stopped | `recall: supervise stop: <reason>`, after any lines for what it did stop | 1 |
| `restart <child>` (`serve`, `embedder` or `chunker`) | stdout: `<child> restarted: pid <old> -> pid <new>` (`<child> restarted: pid <new>` when the child had no process) | 0 |
| `restart <child>`, no supervisor running | `recall: supervise restart: no recall supervisor is running` | 1 |
| `restart <child>`, the child's executable could not be started | `recall: supervise restart: <child> could not be launched; see the supervisor log` | 1 |
| `restart <sidecar>`, the launch is held back (e.g. `port_conflict`) | `recall: supervise restart: <sidecar> was not launched: <reason>; the supervisor retries it under the restart backoff` | 1 |
| `restart <other>` | `recall: supervise restart: "<other>" is not a supervised child; restartable: serve, embedder, chunker` (`cli_validation`) | 1 |
| `restart` with no child, or an unknown action | Parse error and usage (`cli_parse`) | 1 |
| Any action with `--state-dir` | `recall: supervise: --state-dir does not apply; the supervised state directory is serve.state_dir in supervisor.yaml` | 1 |

The `cli_validation` and `cli_parse` rejections are recorded to
`invocation_log` like every other CLI rejection; the other refusals record
nothing.

---

## MCP tools

The MCP surface is served over two transports:

- **Streamable HTTP** on a dedicated loopback listener at
  `127.0.0.1:<--mcp-port>` (default port `7318`). The bind host is structurally
  hard-coded to `127.0.0.1`; no flag, environment variable, or config can expose
  it off-loopback.
- **The `recall mcp-stdio` bridge**, which attaches to that loopback listener
  and re-serves the same session over stdin/stdout for stdio MCP clients (see
  [`recall mcp-stdio`](#recall-mcp-stdio)).

Both transports carry the same three tools via the official
`modelcontextprotocol/go-sdk`, and the tool tables below apply identically to
both. Three tools:

### `recall_query`

Search or browse the index. Returns the shared paginated page envelope.

> **⚠ BREAKING CHANGE — `intent` is required on fresh `recall_query` calls.**
> Every fresh query (any call without a `cursor`) must supply a non-empty
> `intent`. A fresh call that omits it is rejected with:
> `recall_query: intent is required on fresh queries; pass the underlying
> natural-language question verbatim`. Existing MCP clients that do not pass
> `intent` will have all fresh queries fail until they are updated; cursor
> continuations are unaffected. This surface carries no changelog, so this
> callout is the record of the change.

| Parameter | Type | Default | Notes |
|-----------|------|---------|-------|
| `text` | string | (absent = browse) | Query payload. |
| `mode` | enum | `semantic` | `browse`, `lexical`, `semantic`, `hybrid`. Ignored when text absent. Mode semantics as in CLI [Retrieval mode](#retrieval-mode). |
| `source` | string | — | Filter by source. |
| `scope` | string | — | Filter by scope. |
| `author` | string | — | Filter by author. |
| `after` | string (RFC3339) | — | Lower timestamp bound. |
| `before` | string (RFC3339) | — | Upper timestamp bound. |
| `filters` | array of `{key, value?}` | — | Metadata-or-annotation predicates. Absent `value` = any-value key-exists; present `value` (including `""`) = strict equality. Same keys and matching as the CLI `--filter`, including the [connector metadata keys](#connector-metadata-keys) and their `mentions` rule. |
| `half_life_days` | number | Disabled | Recency-bias half-life in days. Same validation as CLI. |
| `intent` | string | **required on fresh queries** | The underlying natural-language question this query serves; pass it verbatim. **Required on every fresh query (no cursor)** — a fresh call that omits it or supplies only whitespace is rejected (see the breaking-change callout above). **Forbidden with `cursor`**: supplying both names `intent` in the cursor-exclusivity offender list. Diagnostics-only — whitespace-trimmed, stored in `query_log.intent`, no ranking effect; empty-after-trim = SQL NULL. |
| `k` | integer | `25` | Page size (max `1000`). |
| `max_total` | integer | `100` | Cumulative cap across the cursor chain. |
| `cursor` | string | — | Resume token. Exclusive with all fresh-query parameters (see [Shared pagination contract](#shared-pagination-contract)). |

Response: the shared `{results, has_more, more_beyond_budget, cursor?, total_matching?, request_id?}`
JSON envelope, including the `more_beyond_budget` truncation-honesty flag (see
[more_beyond_budget](#more_beyond_budget)), which lands identically on both
surfaces. Browse responses add
[`total_matching`](#browse-total_matching); it
is absent on ranked responses. `request_id` is the page-level id described in the
CLI [`recall query` Output](#output) section (mint-on-fresh-query,
echoed-unchanged-on-continuation, absent-not-empty); on a refused query it rides
in the `TextContent` per [Query-refusal request id](#query-refusal-request-id).
Each element of `results` is an envelope described in
[Result envelope shape](#result-envelope-shape) — see that section for
chunk vs. singleton discrimination (`timestamp_range`) and
`matched_constituents` semantics. The filter parameters (`source`, `scope`,
`author`, `after`, `before`, `filters`) apply to chunk envelopes per message,
as described in [Filters on chunk envelopes](#filters-on-chunk-envelopes).

In a [connector deployment](#connector-deployments), every `recall_query` call
is refused.

The tool description states the same browse-truncation guidance the CLI `--help`
carries: no text = browse = newest-first truncation at `k`; add query text to
rank over the filtered population's full history (ranked modes filter-first, no
recency window); prefer `hybrid` for topical or persona questions about an
author.

### `recall_annotate`

Attach tags and key/value entries to an item.

| Parameter | Type | Notes |
|-----------|------|-------|
| `item_id` | integer | Internal item ID (> 0). Mutually exclusive with `source` + `external_id`. |
| `source` | string | Source component. Paired with `external_id`. |
| `external_id` | string | External-ID component. Paired with `source`. |
| `tags` | array of string | Bare tags to attach. |
| `entries` | array of `{key, value}` | Key/value entries. `value` is required (empty string is valid). |

In a [connector deployment](#connector-deployments), every `recall_annotate`
call is refused.

### `recall_status`

Takes no arguments. Returns the `availability.Status` JSON struct — the same
struct `recall status --json` emits, including the
[supervisor block](#supervisor-block) under the same presence rule, and the
mode and connector health of
[Connector deployment status](#connector-deployment-status). `recall
serve` reads the block and the connector health from its own state directory,
so for the same state directory both surfaces return the same block and the
same health.

Pagination for `recall_query` is a `cursor` parameter on the tool itself, not
a separate tool.

### Argument validation

Every tool call's arguments are validated against the tool's input schema at
the MCP boundary, before the handler runs. This holds for all three tools:

- **Unknown properties are rejected.** A property the schema does not declare
  (`additionalProperties: false`) fails validation rather than being silently
  dropped. A misspelled `recall_query` argument such as `{"txet": "…"}` is
  rejected — it does not degrade to a browse. The rejection is returned as a
  tool error (an `isError` result, not a protocol error) naming the offending
  property, e.g.
  `recall_query: invalid arguments: validating root: unexpected additional properties ["txet"]`.
- **Declared `enum` constraints are enforced here.** An invalid `recall_query`
  `mode` (a value outside `browse`/`lexical`/`semantic`/`hybrid`) is caught at
  the MCP boundary and reported in the same wording the CLI uses, each surface
  keeping its own property/flag prefix:

  ```
  recall_query: mode "not-a-mode": not a valid retrieval mode (want one of: browse, lexical, semantic, hybrid)
  ```

  The CLI reports the identical constraint as
  `--mode "not-a-mode": not a valid retrieval mode (want one of: …)`. The
  surfaces share the `not a valid retrieval mode (want one of: …)` wording and
  differ only in enforcement point — a deliberate surface difference: the CLI
  rejects a bad `--mode` in its core-level mode check, while MCP rejects it at
  the schema boundary and restates the schema's enum error in the shared
  wording so the model sees one consistent message across surfaces.
- **Type and `required` constraints are enforced here** as generic
  `<tool>: invalid arguments: …` tool errors.

### Internal errors

An unexpected server fault (a panic) while serving one tool call fails only
that call. The caller cannot assume the call wrote nothing: a fault can land
after a durable write (`recall_annotate` commits the annotation before it
renders the response), so the call's effects are unknown. The failure is
returned as a tool error (an `isError` result, not a protocol error) with
fixed, generic text after the usual tool-name prefix:

```
recall_query: internal error: unexpected server fault; the request failed and its effects are unknown (details are in the server log)
```

The fault's details never reach the caller; `recall serve` logs them, with a
stack, to its stderr (see the
[operator setup guide](../operator/setup.md#9-starting-recall-serve)). The
resident process keeps serving every other call. An internal error is not a
rejection and writes no `invocation_log` row.

The CLI has no counterpart text, by design: each CLI invocation is its own
process, so a fault there already fails only that invocation (Go's panic trace
on stderr, non-zero exit). The one exception is the availability probes that
one-shot `recall query`, `recall annotate` and `recall status` run: a probe
panic is recovered, not a crash — the dependency is reported down and a
`recall availability: recovered panic …` entry goes to stderr (see
[Status is always responsive](../operator/upgrade-and-availability.md#status-is-always-responsive)).

---

## Connector deployments

A state directory is a connector deployment once a connector instance has
been configured in `connectors.yaml`, enabled or not. It stays one: removing
the file or its instances never returns it to open mode (see the
[operator setup guide](../operator/setup.md#a-connector-deployment-is-permanent);
the [ingester architecture](../architecture/ingester.md#1i-deployment-modes-the-latch-and-the-refusal-order)
covers the mark and the refusal order). Without connectors (open mode) nothing
in this section applies.

In a connector deployment, every message read — `recall query` and
`recall_query`, in every mode, fresh or continued with a cursor — and every
annotate — `recall annotate` and `recall_annotate` — is refused, with one of
two fixed texts:

| Condition | Refusal text |
|-----------|--------------|
| `connectors.yaml` is invalid, or missing while the database holds instance data | The config-problem text: `connectors config "<path>" invalid: <problem>`, followed by ` (key <key>, line <n>)` with whichever of the two apply, or, for a name-permanence problem, by ` (instance "<name>"); <what to do instead>`. The problems are listed under [Connector deployment status](#connector-deployment-status). |
| Otherwise | `caller identity missing` |

- **Every caller** gets the same refusal: no caller can identify itself.
  Under a config problem the mode is undetermined and the config-problem text
  is returned, even in a directory that was never a connector deployment.
- **One text, two renderings.** MCP returns the text as a tool error (an
  `isError` result), bare, with no tool-name prefix. The CLI prints
  `recall: <text>` on stderr and exits 1. The two are byte-identical apart
  from the `recall: ` prefix:

  ```
  recall: caller identity missing
  ```

- **Fixed text only.** A refusal carries no results and no counts, and the
  config-problem text never carries a value from the file. A refused query
  writes no query-log row, and a refusal is not an invocation-log rejection.
- **First.** The refusal comes before cursor decode and before the
  availability check, so it is returned even when the query path is down.
- **Status keeps working**: `recall status` and `recall_status` answer as
  usual and add the mode, any config problem and the connector health
  ([Connector deployment status](#connector-deployment-status)).
- **`recall serve` does not start** under a config problem (see
  [`recall serve`](#recall-serve)), so `recall_query` and `recall_annotate`
  only ever return `caller identity missing`.

---

## Shared pagination contract

This section applies identically to both surfaces.

### Pagination unit

One result envelope (a multi-item chunk or a singleton item) counts as one
result against `k` and `max_total`. A chunk envelope containing three
constituent items counts as **1**, not 3. `k` controls the maximum number of
envelopes per page; `max_total` controls the total number of envelopes across
all pages of a cursor chain.

### Defaults and limits

| Parameter | Default | Maximum | Rejection rule |
|-----------|---------|---------|----------------|
| `k` | `25` | `1000` | Non-positive or > 1000 → validation error |
| `max_total` | `100` | — (caller-controlled) | Non-positive → validation error |

`max_total` defaults to `100` across both surfaces. It is documented here
in the shared section to avoid duplication; every surface section above also
states the default.

`max_total` has no service-imposed maximum. Both surfaces accept any value up
to 9223372036854775807, the largest signed 64-bit integer, fresh or carried in
a cursor. A chain delivers every matching result up to its budget, so a chain
at that value delivers the whole matching population and ends with
`more_beyond_budget: false`. A larger value cannot be represented and is
rejected: the CLI reports the `--max-total` flag value out of range, and MCP
returns a `recall_query: invalid arguments: …` tool error.

### Cursor

The cursor is a stateless, opaque, URL-safe base64 token. It encodes the full
normalized query (mode, text, filters, k, max_total, half-life), the frozen
reference time used for recency scoring, the keyset position of the last
delivered result, and the running count of results delivered so far.

The cursor is cross-surface: a cursor obtained from a CLI response can be
resumed via the MCP `recall_query` tool, and vice versa.

The cursor survives service restarts (no server-side session).

### Cursor exclusivity

A call that supplies a cursor alongside any fresh-query parameter is rejected
at the surface. Offending parameters are named in the error message:

```
--cursor is exclusive with fresh-query parameters; remove: --mode, --k
```

(CLI phrasing; MCP uses equivalent field-name wording.)

The `--json` flag and `--state-dir` are presentation and environment — they
are allowed alongside `--cursor`.

### Malformed or version-mismatched cursor

A cursor that cannot be decoded, or that carries a version byte the current
binary does not support, is rejected with an error instructing the caller to
re-issue the query from scratch. The cursor is never silently ignored.

### has-more and final-page cursor

Every page response carries a boolean `has_more` field. When `has_more` is
`false`, the cursor field is absent from the response (not present with an
empty value). A caller should not attempt to resume after receiving
`has_more: false`.

`has_more` signals only that a next page exists under the current cursor chain;
it does not convey how much of the matching population remains uncovered. On
browse responses that magnitude is carried separately by
[`total_matching`](#browse-total_matching).

### more_beyond_budget

Every page response also carries a plain boolean `more_beyond_budget` field
(present on every page, not omitted). It is `false` on every page except the
terminal page of a chain that stopped because the delivery budget (`max_total`)
was exhausted while matching candidates remained, where it is `true`. It means:
**"you were delivered `max_total` results; more matching items exist; raise
`--max-total` / `max_total` to retrieve them."** No count is provided.

`more_beyond_budget` is mutually exclusive with `has_more`: `has_more: true`
implies the budget was not exhausted, so `more_beyond_budget` is `true` only on
a terminal, cursorless page. It resolves the ambiguity a caller paginating to the
end would otherwise face — a budget-exhausted terminal page is `has_more: false`
with no cursor, byte-shape-identical to genuine completion:

```json
{"results": [...], "has_more": false, "more_beyond_budget": true}
```

versus a genuinely complete chain (the caller has everything):

```json
{"results": [...], "has_more": false, "more_beyond_budget": false}
```

The field lands identically on both surfaces (CLI `--json` and MCP), because
both marshal the same `*core.Page` struct verbatim. In the CLI human table a
budget-exhausted terminal page prints a truthful trailer line —
`--- delivery budget (max-total) reached; more matching results exist — raise
--max-total to retrieve them` — where genuine completion prints
`--- (no more results)`.

`more_beyond_budget` carries only the boolean signal, not a magnitude. The exact
remaining/total count on ranked modes (`semantic`/`lexical`/`hybrid`) is deferred
(idea bee b.wxp); today no such count is emitted. On browse the population
magnitude is available separately via [`total_matching`](#browse-total_matching).

### Browse total_matching

Browse responses (any query that resolves to browse mode — no text, or an
explicit `mode=browse`, in which case any text is ignored) carry an additional
`total_matching` field: the full count of items matching the filter, independent
of `k` and `max_total`. Because
browse returns only the newest `k` matches, `total_matching` lets a caller see
the magnitude of what the newest-`k` window omitted — reading, for example,
`"showing newest 30 of 412"` signals that adding query text (which ranks over
the entire filtered history) would surface evidence beyond the newest-`k`
window.

The field is present only on browse responses. Ranked modes
(`semantic`/`lexical`/`hybrid`) omit it entirely (nil pointer, `omitempty`):
their ranking already spans the full filtered population, so there is no
recency-truncation to signal. A browse response over an empty population carries
`total_matching: 0`. It lands identically on both surfaces (CLI `--json` and
MCP), because both marshal the same `*core.Page` struct verbatim; the
CLI human table additionally renders it as the `showing newest N of TOTAL`
trailer line.

**Concurrent-insert skew caveat:** the total count and the returned page are
computed as two separate statements. An insert that lands between them can skew
`total_matching` against the page by one row. This is acceptable for a browse
magnitude hint and is not corrected.

### half_life_days validation

The recency-bias parameter is rejected at the surface for any of the following:

- Zero
- Negative
- `NaN`
- `+Inf` or `-Inf`
- Non-numeric (caught by the flag parser before reaching the query path)

Fractional values are accepted (e.g. `0.5` = 12-hour half-life).

Silent no-ops: the parameter is silently ignored when an explicit time range
(`after`/`before`) is supplied, or when the query has no text payload (browse
mode). Per-source suggested half-lives are advisory-only and are never
auto-applied by the service.

### Chunk-vs-constituent deduplication

A chunk and any of its constituent items are never both present in the same
result set. Deduplication is applied before pagination slicing and holds across
page boundaries for a given cursor chain. Specifically:

- A chunk envelope returned on page 1 suppresses its constituent items from
  appearing as singletons on later pages.
- A singleton item returned on page 1 suppresses the chunk that contains it
  from appearing on later pages.

The pagination keyset uses the smallest constituent item ID as the stable key
for chunk envelopes, so cursor continuation correctly positions pages relative
to chunk results. Cursor semantics are otherwise unchanged from the singleton
case.
