# Topics: search

Part of the [Topics design](topics.md), which indexes every section. Lexical matching and scoring, and internal semantic and hybrid search.

## 21. Lexical matching and scoring

Topic search finds an owner's values by words. The operation is
`internal/core/topics_search.go`, the lexical read `internal/store/topic_lexical.go`
and the cursor `topic_search` in `internal/core/cursor.go`. The caller contract
(parameters, result shape, refusal texts) is in
[topic-reads.md](../reference/topic-reads.md#recall-topic-search), with paging
in the [Shared pagination contract](../reference/pagination.md);
this section is the matching and scoring design.

### The lexical document

A value's lexical document is two rows matched and scored as one: its own row in
the owner's value index and its Topic's one row in the owner's key index, the
Topic's key document (§10). Keys live in one document per Topic, so a change to a
Topic's keys (an alias add or alias remove, §22, or a merge, §23) rewrites at most two index rows,
whatever the Topic's size; a
per-value copy of the keys would rewrite a row for every value. A Topic's keys therefore act as part of each of
its values for search, and a query naming only a key reaches the values the key
names.

### Query words

- The text is split on whitespace and each word becomes one quoted FTS5 phrase,
  quoted by the function message search uses, so no input can inject an FTS5
  operator.
- FTS5's own tokenizer decides which words are tokenless (punctuation only, an
  emoji); no Go-side character class does. The check runs the words through a
  private in-memory FTS5 table with the owner indexes' tokenizer and reads back,
  through its vocabulary table, which words produced a token. It never touches
  the database file, so the one-shot CLI's read-only open stays read-only, and
  nothing persists between calls.
- Tokenless words are dropped. A query whose words are all tokenless matches
  nothing: an empty page, not an error.

### Matching

- **All words.** A live value matches when every remaining word matches its own
  row or its Topic's key document. Different words may match different rows.
- **Any word.** The store also offers the form where one matching word is enough.
  The internal hybrid path uses it (§25).
- **A word never spans the two rows.** A word that tokenizes to several tokens is
  one phrase and matches inside a single row; its tokens are not split between
  the value and the key document. Combining words preserves each quoted phrase.
- **A key-only query matches every live value of its Topic.** Every word is in
  the key document, so each value of the Topic matches.
- **Case and accents.** Matching is case- and accent-insensitive through the
  indexes' tokenizer, as message search is, with no full case folding. Key
  resolution (§12) is different: it folds fully.

### Scoring

The score is the negated `bm25()` of the value row plus that of the key document,
each computed for all the remaining words joined by OR over its own index; a row
that matches none of them adds 0. Higher is better. When the Topic's keys hold no
query word, the score is exactly message lexical search's score for that row
under the same statistics, which is why ordering behaves as message search does.
There is no recency weighting.

### Statistics

Each owner has its own two indexes (§10), so a query's scores depend only on the
owner's own rows and one owner's data never shifts another's scores. Within an
owner, the value index also holds the rows of staged values and of values awaiting
purge until they are published or purged: they count in the statistics and never
match (§11). So scores may shift while a staged write or clean-up of that owner is
outstanding; otherwise a repeated search over unchanged data returns identical
results, order and scores. A test that compares scores waits for both first.

### Ranking and order

A result's place is its score descending, then the folded display key of its Topic
ascending (bytewise, which is code-point order), then its position ascending, a
total order. A search ranks the top `max_total` + 1 candidates (saturating) on
every page, one more than the budget so the last page can tell that results remain
beyond it, and a page takes the candidates strictly after the cursor's place.

### Scope and chains

- Scope is one Topic (`key`) or every live Topic of the owner. Search reads no
  message data and takes no lease, and it never waits for a staged write (§9).
- `found` appears only within one Topic, and `display_key` only across Topics; it
  is the Topic's display key, never an alias. A Topic that is not live reads as
  not found.
- Every page re-runs the search with the chain's frozen parameters (mode, text,
  scope, `k`, `max_total`), over one store snapshot, and resumes after the last
  result of the previous page. A within-Topic chain follows its Topic by
  owner-local number. The default budget is 100, so a default chain stops there
  and reports `more_beyond_budget`.
- The `topic_search` cursor is §17's; it holds the frozen mode and text, the
  scope, and the last result's place, with the score as the exact bits of the
  floating-point value, so the resume comparison is bit-exact.

### Modes and the refusal

There are three modes, `lexical`, `semantic` and `hybrid`; the default is
semantic. A call's effective mode is the one supplied, else the default. The
8,000-byte limit on `text` (the embedding bound) applies at tier 5 only when the
effective mode is semantic or hybrid, so an over-limit text beside `browse` reports
the mode error and an invalid mode never triggers the limit. Tier 5 checks, in
order: `text` (required, valid UTF-8, the limit), `key`, `mode`, `k`, `max_total`.

Both surfaces supply the embedding inputs for semantic and hybrid search;
§25 defines their query embedding, tier-6 availability and terminal whole-input
refusal. Lexical search consults no embedder.

### The read bound

Search is not under §14's 1,000-value-row bound. Across Topics, one combined
value MATCH joins the quoted phrases with AND for all words or OR for any word.
Topics whose key document matches query words add key-assisted candidates:
indexed Topic/source reads enumerate their stored values, including sources
awaiting physical merge completion. For all-word queries, a rowid-bounded
value MATCH checks the phrases not satisfied by the key document and exact
membership in that Topic's stored values. A key document that satisfies the
query alone adds all its stored values directly; for any-word queries, any
key match does so. Candidate IDs are deduplicated before ranking. Within one
Topic, a separate statement enumerates its stored value IDs through the Topic
index, including sources awaiting physical merge completion. Value matching
and scoring seek that set's minimum-to-maximum FTS rowid range and check exact
membership, so interleaved values outside the scope cannot become candidates.
The shared key document is checked once per query word; the remaining phrases
form one value MATCH with AND for all words or OR for any word. When the key
document satisfies the query alone, every scoped value is a candidate.

An across-Topic read first probes the owner's key index for any query phrase
in the same read snapshot as ranking. When none matches, ranking uses the
combined value FTS cursor directly, without materializing candidate IDs or
score tables. The bundled `recall_bm25` scorer shares native BM25 statistics,
cache and arithmetic while counting each phrase's occurrences directly; it
avoids constructing a merged occurrence array. Topic indexes have one column
and use default weights, so the scorer counts position-varint terminating
bytes rather than decoding offsets. Explicit weights and multi-column indexes
retain the position-list iterator and weight-addition order. Its exact score
bits are checked against native `bm25`, whose occurrence enumeration remains
independent
([SQLite bundle](../../internal/sqlitewasm/README.md#topic-bm25-scorer)).
The score retains the value-plus-zero addition for a missing key score.

When a key document matches, scoring uses one materialized `bm25()` pass per
index, never a separate FTS cursor per candidate (which would repeatedly scan
posting lists). Within one Topic the scoring cursors use the same value range
and the target's key row, retaining owner-wide BM25 statistics. Both scopes
share liveness, merge placement, score arithmetic, ranking and cursor order; scoped ranking
seeks each candidate value by primary key.

The per-bot value cap bounds live values, not physical search work (§14).
Scoped enumeration also includes staged and unpurged rows; FTS work depends
on the retained rows and rowid span, which may include other Topics.
A key match can require ranking every live value of the scoped Topic.
Only the top `max_total` + 1 are retained. The read snapshot writes nothing,
and it is not a by-bytes lookup, so it charges no read counter.

### Cost

Separate value rows and shared key documents keep key changes cheap. Scoped
reads avoid owner-wide candidate expansion, but cost still depends on the
rowid span and matching population; a single Topic holding the owner's entire
population remains a broad read. The
[test-writing-topics.md, Timing exceptions and measurements](../guides/test-writing-topics.md#timing-exceptions-and-measurements)
defines the local timing regression, its workload shapes, concurrency
evidence and headroom thresholds. Compliance with
[§26](topics-bounds.md#26-performance-targets) requires the real release gate.

## 25. Internal semantic and hybrid search

CLI and MCP execute the same core paths in `topics_semantic.go` and the store
KNN read. Serve's search closure passes `WithTopicSearchEmbedder` with
`rt.Embedder` and `rt.TopicEmbedderProbe`. The CLI passes
`WithTopicSearchEmbedderResolver` around the existing `resolveEmbedder`, called
lazily once after all tier-5 checks and the off refusal. Both pass
`WithTopicSemanticSearch`: serve uses its retained startup value, the CLI its
invocation's lenient read (see the [switch contract](semantic-search.md#semantic-search-switch)).
Core alone makes the mode decision; lexical search and other Topic operations never consult these inputs. The
shared description in `topics_describe.go` is both CLI long help and the MCP
tool description; no tool schema or registration differs by mode.

Adds create no vectors inline. The [Topic embed worker](topics-embedding.md#the-topic-embed-worker)
embeds eligible values in the background; until a current-model vector is
recorded, semantic pages omit the value and count it as not yet searchable,
while hybrid can return its lexical match.

### Query embedding and refusals

The shared runtime availability resolver uses `tei.Client.Health`: a
`GET /info` with valid JSON and a nonempty `model_id`, with no inference
request. Serve and one-shot status, message queries and semantic/hybrid Topic
search use this metadata check under the availability probe deadline (500 ms
by default). It establishes HTTP and model-metadata availability, not inference
correctness, so queued embeddings do not consume the health budget. Actual
embedding calls still detect inference failures. Startup validation uses
`tei.Client.Probe`, which also embeds a probe input to measure the served
dimension for the model-config gate; the runtime health check does not replace
that validation.

After all tier-5 checks and effective-mode/cursor resolution, core returns the
tier-6 semantic-search-off catalogue error when off, before resolving, probing
or calling an embedder or reading the current model. This includes default mode
and valid continuations; lexical search and writes ignore the switch. When on,
absent inputs, failed resolution, a down probe or no recorded current Topic
model give `embedding backend unavailable` without an embed call. Backend details never reach the caller. An available query is
embedded once per page as one input with `WithNoTruncation`, bypassing recall's
background embedder gate. The query can still queue behind background inference
inside TEI; metadata health requests avoid that inference queue. Embedding
precedes the page's read snapshot to avoid holding that snapshot during a slow
backend call; the snapshot re-reads the current Topic model and refuses if none
is recorded.

Only a single-input rejection with status 400, 413 or 422 gives
`text: too long for the embedding backend; shorten the query`. This terminal,
tier-less refusal follows every other check, and returns no answer or truncated
text. Every other failure means `embedding backend unavailable`: status 0
(an undecodable rejection), other 4xx statuses, 5xx statuses, transport errors,
timeouts, a wrong vector count or dimension, and non-finite vectors. Status 0
cannot establish that the backend refused the input whole; query classification
therefore has its own rule rather than the worker retry classifier.

### Legs, ordering and chains

Semantic search ranks the live in-scope candidates described in
[Vector partitions and KNN forms](topics-storage.md#vector-partitions-and-knn-forms) by negated
vector distance, with no cutoff or recency weighting. Values awaiting
re-embedding after a key change, or failed values with a recorded current-model
vector, rank on that existing vector.

Hybrid reads the [any-word lexical leg](#matching) and the semantic leg in the
same snapshot. Each leg ranks the top `max_total` + 1 candidates, saturating,
on every page. Core fuses their ranks with the message constant `rrfK` = 60;
a value in both legs adds both reciprocal-rank contributions. Values without
a recorded current-model vector participate only through lexical matching.
Hybrid never falls back to lexical when embedding fails.

Both modes use §21's total order, frozen chain parameters, exact score-bit
cursor encoding and strict resume after the previous result. Page size, the
remaining delivery budget, `has_more` and `more_beyond_budget` use the same
rules as lexical search. Admin with a target reads that owner's scope exactly
as the owner would.

### Not-yet-searchable count

Every semantic and hybrid page includes `not_yet_searchable`, including 0;
lexical pages omit it. It counts live in-scope value rows without a recorded
current-model vector in the page's snapshot, using the same
`topicNoCurrentVectorSQL` predicate as status (§18). Values awaiting purge never
count. Values awaiting re-embedding, and failed values that still have a
current-model vector, do not count. A physically present vector not recorded
on its value row does not make it searchable or change its derived state
(§18). With no recorded model the store
counts every live in-scope value, while core refuses the search. An unknown
owner or Topic gives no hits and a zero count; a within-Topic chain whose Topic
disappears returns the not-found page with count 0.
