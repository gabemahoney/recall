# Query results

What [`recall query`](query.md#recall-query) and
[`recall_query`](query.md#recall_query) return. Both surfaces marshal the same
page, so everything here holds on both.

## Output

| Flag | Notes |
|------|-------|
| `--json` | Emit results as JSON instead of a human table. Allowed alongside `--cursor`. |

JSON is the shared `*core.Page` struct,
`{results, has_more, more_beyond_budget, cursor?, total_matching?, request_id?, matched_posters?}`,
byte-identical to the MCP response. `total_matching` is on browse pages only
([Browse total_matching](pagination.md#browse-total_matching)) and
`matched_posters` only with the [poster filter](query.md#poster-filter).

The human table has one row per result envelope, with source, scope, a
short text preview and score. Use `--json` to read the excerpt. Then,
in order:

- a `--- posters by item:` block when any result has
  [`posters`](#posters-on-result-envelopes);
- on browse,
  `--- showing newest N of TOTAL matching (browse is newest-first; add query text to rank over the full history)`;
- with `--poster`, the [`--- matched posters:`](query.md#poster-filter) line;
- the pagination trailer
  ([more_beyond_budget](pagination.md#more_beyond_budget));
- `--- request_id: <uuid>`, last, omitted when the id is empty.

`request_id` is page-level, not per result: an RFC 4122 v4 UUID minted when a
fresh query runs and echoed unchanged on every continuation page of that
chain, the final page included. It follows the absent-not-empty rule: the key
holds the id whenever the chain has one and is omitted (never an empty
string) on a continuation from a cursor that carries none, so absence means
"no id", never "final page". This is the canonical statement of the field.

### Query-refusal request id

When availability refuses a query (`503`), including when semantic search is
deliberately off, each surface carries the page's `request_id` beside the
byte-identical refusal reason:

- **CLI:** `request_id: <uuid>` on its own stderr line first, followed by
  `recall: <reason>` on the next stderr line.
- **MCP:** a newline and `request_id: <uuid>` appended to the reason in the same
  `TextContent` (not a second content block).

An empty id is omitted, leaving the refusal byte-identical to the pre-id
shape. Refusals for semantic or hybrid queries while off, or during a
connector deployment's embedder outage, use this shape too
([Retrieval mode](query.md#retrieval-mode)). Continuations retain the cursor's
request ID; a cursor without one adds no ID line. The
[caller and config-problem refusals](connector-deployments.md#caller-refusals)
never carry a `request_id` line. Refusal reasons and the availability failure
matrix are canonical in
[Availability semantics](../operator/availability.md#reason-strings).

## Result envelope shape

A result is a **singleton item envelope** (one constituent) or a **chunk
envelope** (two or more), returned when a chunk of adjacent messages matched
directly (FTS on chunk text or KNN on chunk embeddings). `timestamp_range` is
present on every chunk envelope and absent on singletons: it is the
wire-visible discriminator.

### Conversation at ingest

JSON and MCP results carry `conversation_name` and `conversation_kind` from
the message's stored ingest metadata. The name is omitted when unknown; kind
is `public_channel`, `private_channel`, `dm` or `group_dm`. Rows without these
stored fields omit them. Later renames or kind changes do not update old
messages' snapshots, so these fields do not report current conversation state.

Each `constituents` and `matched_constituents` entry carries its own snapshot.
A singleton also carries its snapshot at envelope level. A chunk carries the
pair at envelope level only when **every** constituent agrees on both fields,
including context messages: if either differs, both envelope fields are
omitted. A known name and an unknown name disagree. If all names are unknown
and kinds agree, only `conversation_kind` is present.

The readable CLI format stays unchanged. The added JSON fields count toward
the shared [page size limit](pagination.md#query-page-size), so page breaks
and cursors can change on either surface.

Singleton (`scope`, `author` and `topic_summary` elided):

```json
{
  "score": -0.42,
  "mode": "lexical",
  "source": "work",
  "conversation_name": "general",
  "conversation_kind": "public_channel",
  "text": "...",
  "timestamp": "2026-03-15T10:22:00Z",
  "constituents": [
    {"item_id": 17, "source_ref": "https://acme.slack.com/archives/C0123/p...", "conversation_name": "general", "conversation_kind": "public_channel"}
  ],
  "matched_constituents": [
    {"item_id": 17, "source_ref": "https://acme.slack.com/archives/C0123/p...", "conversation_name": "general", "conversation_kind": "public_channel"}
  ]
}
```

Chunk spanning a rename, with one lexical match. The envelope omits both
conversation fields; each constituent retains its own snapshot:

```json
{
  "score": -1.23,
  "mode": "lexical",
  "source": "work",
  "text": "...",
  "timestamp": "2026-03-15T10:24:00Z",
  "timestamp_range": {
    "start": "2026-03-15T10:22:00Z",
    "end":   "2026-03-15T10:24:00Z"
  },
  "constituents": [
    {"item_id": 10, "source_ref": "https://acme.slack.com/archives/C0123/p...", "conversation_name": "general-old", "conversation_kind": "public_channel"},
    {"item_id": 11, "source_ref": "https://acme.slack.com/archives/C0123/p...", "conversation_name": "general", "conversation_kind": "public_channel"},
    {"item_id": 12, "source_ref": "https://acme.slack.com/archives/C0123/p...", "conversation_name": "general", "conversation_kind": "public_channel"}
  ],
  "matched_constituents": [
    {"item_id": 11, "source_ref": "https://acme.slack.com/archives/C0123/p...", "conversation_name": "general", "conversation_kind": "public_channel"}
  ]
}
```

**`matched_constituents` semantics:**

- **FTS chunk hit** (lexical, or hybrid's lexical leg): only the constituents
  whose own text contains at least one query token (case-insensitive). Count
  hits over `matched_constituents`, not `constituents`. The chunk FTS leg
  matches any query token, deliberately recall-oriented: a chunk containing only
  "deploy" surfaces for "deploy failure" even with no item-level hit, and
  `matched_constituents` keeps precision. The item FTS leg keeps its stricter
  matching.
- **KNN chunk hit** (semantic, or hybrid's semantic leg): every constituent,
  because the chunk embedding represents the whole chunk.
- **Singleton:** equal to `constituents`.
- **Fallback:** when token matching finds no constituent text (the match was in
  normalized chunk text only), every constituent is included.

With any filter active, each list above, fallback included, is narrowed to the
constituents that pass every filter on their own, and a chunk left with none
is dropped from that leg (see
[Filters on chunk envelopes](query.md#filters-on-chunk-envelopes)).

### Text excerpts

In every mode, `text` contains at most 2,000 Unicode code points, including
omission markers and separators. Whole text within this limit is unchanged;
the [page size limit](pagination.md#query-page-size) can shorten it further.

| Field | Meaning |
|-------|---------|
| `text_truncated` | `true` when `text` omits any of the original text. Omitted when text is whole. |
| `text_full_length` | Length of the original item body or chunk aggregate in Unicode code points, before any shortening. Omitted when text is whole. |

For a long chunk in lexical or hybrid mode, anchors are messages matching
query terms that also pass every active filter. Anchors with more distinct
query terms come first, with time order breaking ties. Each anchor's body is
added before its previous and next message, as space allows. Semantic mode,
or a chunk with no qualifying anchor, keeps the head (earliest messages).

Selected pieces are displayed in time order: adjacent bodies are joined by
`\n`, gaps by `\n…\n`. A body too long to fit is cut at its last fitting line
break, else whitespace, else a Unicode code-point boundary, with `…` marking
omitted text. A shortened anchor starts near its first query-term occurrence
if the head would miss it. Long singletons use the same line, whitespace and
code-point cuts from the head.

`constituents`, `matched_constituents`, timestamps, source references and
`topic_summary` still describe the whole result, including messages absent
from `text`. To read needed omitted text, [fetch](fetch.md) the `item_id`
values from `constituents`, or `matched_constituents` for matching messages
only. Paging retrieves further results; fetch retrieves omitted message text.

### Posters on result envelopes

Any envelope, in any mode, can carry `posters`: one entry per distinct author
of its constituents that is a known poster, in order of first appearance.
Matched and context constituents both count.

| Field | Type | Notes |
|-------|------|-------|
| `poster_id` | string | The poster ID, `<instance>:<native-id>`. |
| `names_at_ingest` | array of string | The distinct author names recorded at ingest on this envelope's constituents by this poster, in constituent order. Never `null`; `[]` when none recorded a name. A rename after ingest never changes it. |
| `current_name` | string or `null` | The poster's current name; `null` when unknown. |

- **Absent without poster authors.** Open mode has no poster records (only
  connector ingest creates them), and legacy Slack items' authors are not
  poster IDs, so their envelopes carry no `posters`.
- **Relation to `author`.** A singleton always carries `author`; when that
  author is a known poster, `posters` has one entry with that `poster_id`. A
  chunk has no `author`; `posters` shows who wrote it.
- **Relation to `matched_constituents`.** `posters` covers every constituent,
  so it can name authors of context messages that did not pass the filters.
- **Names at ingest** are the names messages were recorded under, not always
  the names in use when posted (see
  [Hits show the name recorded at ingest](connector-deployments.md#hits-show-the-name-recorded-at-ingest)).

```json
{
  "timestamp_range": {
    "start": "2026-03-15T10:22:00Z",
    "end":   "2026-03-15T10:24:00Z"
  },
  "posters": [
    {"poster_id": "work:U0EXAMPLE01", "names_at_ingest": ["Example Name", "Example Poster"], "current_name": "Example Poster"},
    {"poster_id": "work:U0EXAMPLE02", "names_at_ingest": [], "current_name": null}
  ],
  "constituents": [
    {"item_id": 10, "source_ref": "..."},
    {"item_id": 11, "source_ref": "..."},
    {"item_id": 12, "source_ref": "..."}
  ]
}
```

The CLI's `--- posters by item:` block has one line per result with
`posters`, keyed by the row's item cell, showing names at ingest (`-` when
none) and the current name (`-` when unknown):

```
--- posters by item:
  10@ref: work:U0EXAMPLE01 (at ingest "Example Name", "Example Poster"; current "Example Poster")
  40: work:U0EXAMPLE02 (at ingest -; current -), work:U0EXAMPLE03 (at ingest "Other Name"; current "Other Name")
```

## Score field convention

Every envelope carries `score`, higher always better:

| Mode | Score meaning | Range | Notes |
|------|--------------|-------|-------|
| `browse` | Always `0` | exactly `0` | Timestamp-ordered; no ranking signal. |
| `lexical` | BM25 relevance, negated (`−bm25(...)`) | `(-∞, 0]` | `0` only at the exact BM25 zero boundary. |
| `semantic` | Negated cosine distance (`−distance`) | `(-∞, 0]` | `-0.70` is more relevant than `-1.20`. vec0's distance is lower-is-better, so recall negates it. |
| `hybrid` | Reciprocal-rank fusion (RRF) score | `(0, 2/61 ≈ 0.033]` | Sum of `1 / (60 + rank)` over the legs where the item appears. The maximum needs first place in both legs; most items appear in one leg, so scores cluster well below it. |

These hold before recency bias. A chunk reached through individual messages
takes the maximum of their scores. In lexical and semantic modes its score is
the maximum of that folded score and its direct chunk score, when both paths
find it. In hybrid mode the direct chunk legs are RRF-fused separately from
the item legs, and the chunk takes the maximum of its direct and folded RRF
scores. Raw BM25 and distance scores are never compared with RRF scores. A
merge keeps the chunk's `matched_constituents` and other metadata, and emits
the chunk once.

With `--half-life-days`, `lexical`, `semantic` and `hybrid` scores are
multiplied by `2^(−age / half_life_days)` before the final sort, which stays
score-descending. Browse returns before the decay stage, so its scores stay
exactly `0`.
