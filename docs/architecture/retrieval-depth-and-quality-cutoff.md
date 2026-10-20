# Retrieval depth and quality cutoffs: why ranked search stops at 101 candidates, and where to draw the line instead

Scope: message search; Topic leg depth, fusion and exact boundary ties are in [topics.md §25](topics.md#25-internal-semantic-and-hybrid-search).

**Status: research analysis, 2026-09-20.** Written in response to the product
owner's question about `retrievalLimit := maxTotal + 1`
(internal/core/pagination_engine.go QueryPage): *"for ranked search the system never
looks at more than 101 candidates. why? There are probably best practices for
returning matches that meet some level of quality and then drawing a line
somewhere."*

Companion decisions already made and **not** relitigated here (2026-09-20):
truthful truncation reporting is bug **b.rgh**; caller-chosen page size
(default 25) is **b.h7s**; a boolean "there are more" is sufficient for now and
an exact remaining count on ranked modes is deferred.

Evidence in this document is tagged: **[source]** = read in this repo at
commit 6135f7a, **[measured]** = experiment run against the eval corpus
(commands and output shown in the appendix), **[lit]** = outside literature,
with URL.

## Current behavior: b.kvm and b.qu7

This update supersedes the single-shot and dropped chunk-score descriptions
below; the original research is preserved.

Ranked depth counts envelopes. Paginated queries already deepen item legs to
`max_total + 1` envelopes (or exhaustion). Single-shot `core.Query` also
deepens to its validated `k` (default 25) envelopes or exhaustion, then caps
at `k` after direct chunk scoring, sorting, recency decay and deduplication.
Hybrid retains the full item-leg union before folding; the envelope target
is not a hard cap on that union or on the pool before pagination.

Direct chunk legs keep their starting depth. When a chunk is already folded,
lexical and semantic scores MAX-merge on the mode's scale. Hybrid separately
RRF-fuses the direct chunk legs, then MAX-merges with folded item RRF; raw
scores are never compared with RRF. Merging preserves existing matched
constituents and other envelope metadata. CLI and MCP use the paginated path;
testkit runners and the eval `score-probe` use single-shot `core.Query`.

---

## 1. Why 101 today

### The constraint chain

Pagination is stateless (SR-5.4): the cursor is the only state between pages,
and a chain must deliver **no overlap and no omission** across pages. The
engine achieves that by requiring every page of a chain to recompute the *same
total order* over the *same candidate pool*, then keyset-slicing its page out
of it. That works only if the retrieval depth is a **pure function of the
cursor-frozen normalized query** (and the store it reads) — if page 3
retrieved deeper than page 1 and the deeper retrieval reshuffled the order,
items would repeat or vanish across pages. **[source]**
pagination_engine.go QueryPage.

The only depth-shaped value inside the frozen normalized query is `MaxTotal`
(default `DefaultMaxTotal = 100`, internal/core/pagination.go; frozen into
the cursor, no upper bound at either surface). So the engine sets the
retrieval limit to `maxTotal + 1` for **all** modes (QueryPage). The `+1` is
the has-more probe: after slicing a page, if more than `pageSize` candidates
remain, `moreCandidates = true` (QueryPage). The uniform
depth (rather than the earlier mode-split) was the "deep fusion" decision
recorded in /tmp/hybrid-mode-analysis.md.

The limit is counted in **envelopes**, as `max_total` and the probe are.
Browse returns singletons, so its limit is `maxTotal + 1` items. The ranked
modes' item legs rank items, and the chunkify fold (readChunkifySnapshot,
then chunkifySnapshot.fold, chunkify.go) turns every hit in a chunk into
that chunk's one envelope, so `maxTotal + 1` ranked items can fold into
fewer envelopes. If the legs stopped there, the probe slot and then delivery
slots would go to extra constituents of a chunk already in the list, while
matching items ranked below the cut went unseen: the chain would under-deliver
and report `more_beyond_budget` false with results remaining. The item-leg
depth is therefore

> the smallest depth ≥ `maxTotal + 1` whose hits fold into at least
> `maxTotal + 1` envelopes, or the legs' whole population when no depth does.

`foldItemHits` finds it: it ranks at `maxTotal + 1`; while the fold is short
and the legs have more, it re-ranks at doubling depths; then it
binary-searches back to the smallest sufficient depth, counting and folding
against the deepest round's chunkify snapshot (one consistent read, SR-2.3).
For a single leg (lexical, semantic) a shallower ranking is a prefix of the
deepest one. Hybrid re-fuses the legs' shallower prefixes, and RRF order
changes with leg depth, so its shallower fused list is a subset of the deeper
one, not a prefix. The search needs only the subset: the deepest snapshot
covers every shallower hit, and the fold count only grows with depth.
The depth does not depend on the doubling schedule (up to vec0 tie handling
at the cut, §4 item 3), and every page of a chain runs the same rankings, so
every page sees the same total order. Hybrid deepens both legs together, so
its depth stays uniform. On a store without chunks, or where constituents do
not crowd the head, the depth is `maxTotal + 1`. Pinned by
`TestFoldItemHits_DepthIsTheMinimalSufficientOne` (item_legs_test.go) and the
chunked-boundary tests in more_beyond_budget_test.go. **[source]**
item_legs.go foldItemHits (b.vwm).

The direct chunk legs rank chunks, so their depth (`maxTotal + 1`) already
counts envelopes and is not deepened. They run after the fold, and a chunk
the fold already holds keeps its folded score; the chunk leg's hit for it is
deduplicated away. Deepened item legs reach more chunks through
lower-ranked constituents before the chunk legs run, so such a chunk can
rank below where its own chunk-leg score would put it (open ranking risk
b.qu7).

The list QueryPage slices therefore holds at least `maxTotal + 1` envelopes
whenever the matching population does (up to the direct chunk legs'
`--after`/`--before` caveat, below), so neither the budget nor the probe is
spent on a chunk's extra constituents. A stronger claim, that no
item-derived envelope left below the depth could rank among the first
`maxTotal + 1`, holds only for the head-stable modes (lexical, semantic)
without recency decay. There a folded chunk scores as its best constituent,
so each of the fold's `maxTotal + 1` envelopes scores at least as high as
any item left out. It does not hold in two cases:

- **Hybrid.** RRF fused scores change with leg depth, so an item left below
  the depth could fuse higher at a deeper one (§2).
- **`--half-life-days`.** applyRecencyDecay re-scores the list after the
  fold, so a recent item left below the depth could outrank a delivered one
  once decay applies.

Both limits come from ranking at any fixed depth and predate the
envelope-counted depth (b.vwm). Deepening does not widen them: it only adds
items to the ranking, so it leaves out a subset of what `maxTotal + 1` would.

Single-shot `core.Query`, which has no retrieval limit, ranks once at its `k`
and does not deepen, so it can return fewer than `k` envelopes when
constituents fold (open bug b.kvm). No CLI or MCP path uses it; its callers
are testkit runners and the eval `score-probe`.

The `+1` saturates at the int maximum. At `max_total` = 9223372036854775807
(`math.MaxInt`) the depth is `maxTotal` itself, with no probe slot. That loses
nothing: no chain can deliver that many results, so the budget is never the
binding stop and `more_beyond_budget` is never owed. Every mode still reads a
positive depth as paginated, so the chain delivers the whole matching
population. **[source]** pagination_engine.go QueryPage (b.im2).

### What is actually *required* vs. what is a *choice*

It is important to split the constraint precisely, because the code comment
blends two different things:

- **Required for pagination correctness:** the depth must be *frozen per
  chain* — some deterministic function of the cursor-frozen query. For hybrid
  this is load-bearing: RRF fused order is leg-depth-sensitive (§2, measured),
  so a depth that varied page-to-page would genuinely break SR-5.4. For
  browse/lexical/semantic the modes are head-stable (deeper retrieval only
  extends the tail), so correctness alone would tolerate varying depth there —
  with one tie-handling caveat, see §4.
- **A design choice, not a requirement:** that the frozen depth *is*
  `maxTotal + 1` envelopes. Nothing about SR-5.4 forces depth to equal the
  delivery budget. Any pure function of the frozen query — `3*maxTotal + 1`,
  a constant 500, a separate frozen `depth` field — satisfies page-invariance
  identically. The equality is "don't retrieve more than the chain can ever
  deliver, plus the probe": a cost bound that happens to reuse the budget
  number.

So `maxTotal` is doing **two jobs**: (a) the delivery quota (checked in
QueryPage), which is what the caller means by it, and (b) the
candidate/ranking depth for every mode (the retrieval limit QueryPage derives
from it), which the caller almost certainly does not mean by it. For browse, job (b) is harmless (browse
order doesn't depend on depth). For lexical and semantic, (b) bounds the
reachable tail. For hybrid, (b) *shapes the ranking itself*, including the
first page (§2).

### Correction to the question's framing

"The system never **looks at** more than 101 candidates" is not literally
true, and the distinction matters:

- The semantic leg **scores every candidate in the filtered population**: vec0
  KNN is an exact brute-force scan (§4), so every embedding passing the filter
  gets a distance computed; only the *retained* set is capped at
  `retrievalLimit`. **[source]** internal/store/embeddings.go KNNSearch.
- The lexical leg with pair predicates fetches the **full ranked match set**
  (`limit = 0` when `HasPairs()`, lexicalLeg.rank in
  internal/core/query_lexical.go) and caps after Go-side filtering.

What the 101 actually bounds is the **retained, orderable, deliverable pool**
of envelopes — what fusion sees (hybrid; on a chunked store the legs retain
as many items as it takes to fold into 101 envelopes) and what a chain can
ever emit (all ranked modes).
Relatedly, *filtered queries where predicates shrink the pool after
retrieval* do **not** occur, apart from one time-only case on the direct chunk
legs (below). Both item legs are filter-first: semantic pushes the candidate
IDs into the KNN as a `row_key` pre-filter (SR-5.2), and lexical evaluates
pairs on an unbounded fetch before applying k. The cap is applied to an
already-correctly-filtered population. **[source]** query_semantic.go
newSemanticLeg and semanticLeg.rank, query_lexical.go lexicalLeg.rank.

The `row_key` candidate pushdown into the KNN holds for any candidate count,
including one, on item and chunk KNN alike. **[source]** store/embeddings.go
KNNSearch (b.x4h).

Candidates with no vec0 row under the active model, such as items not yet
embedded, are dropped from the IN-set inside the KNN statement. The leg ranks
the embedded remainder. A candidate set with no embedded member returns no
hits and never widens to an unconstrained KNN. The drop is required: in
sqlite-vec v0.1.6 with a TEXT primary key, one IN-set key with no vec0 row
makes the whole KNN return zero rows and no error. The drop reads vec0's
internal `embeddings_rowids` shadow table (`id` column), where vec0 maps TEXT
keys to rowids. The pin test `TestVec0RowidsShadowTableMirrorsRowKeys`
(internal/store/vec_test.go) and the [Topic vector-space layout pins](topics.md#vector-space)
in that file fail if a sqlite-vec bump breaks their shadow-table assumptions; the
row-key pin covers table or column renames and mappings that stop matching
the live row keys. At query time, a renamed table or column makes every
candidate-constrained KNN fail
with a "no such table" or "no such column" error. The column reference is
table-qualified, so a column rename errors rather than silently binding to
`json_each`'s own `id` column. **[source]** store/embeddings.go KNNSearch
(b.xtx).

vec0 in sqlite-vec v0.1.6 rejects a `k` above 4096 in one KNN statement
(`SQLITE_VEC_VEC0_K_MAX`). `retrievalLimit` has no upper bound, so KNNSearch
never binds more than 4096 to `k = ?`. It first cuts k to the candidate-set
size, since a set cannot yield more hits than it has candidates. A k still
above 4096 runs as a sequence of statements of at most 4096 rows each. Each
later statement drops the candidates already returned from the IN-set.
Together they return the exact top-k in distance order, with no repeats, for
any `--max-total`. An empty or nil candidate set returns no hits and reads
nothing. Only the explicit `KNNQuery.Unconstrained` intent (used by store
tests; no query path sets it) ranks with no IN-set. It cannot be paged, so a
k above 4096 there is an error rather than a truncated top-k. Both query
legs, item and chunk, always pass a candidate set. The store constant `vec0MaxK` must
track the pinned sqlite-vec version. **[source]** store/embeddings.go
KNNSearch (b.e4t).

The direct chunk legs (chunk FTS and chunk KNN) are filter-first too. Their
SQL pushes down chunk-level source, scope and time-span overlap. When
`--author`, `--poster` or a `--filter` pair is active, both legs also push
down SR-5.2 admission as an EXISTS over the constituents: a chunk is a
candidate only if one constituent passes author, poster, per-constituent time
and every pair together. The poster filter is evaluated per constituent as
membership of its author in the resolved poster set (SR-9.1); a filter that
matched no poster admits no chunk, so the legs read nothing. Pairs are
evaluated in Go (SR-1.6), so they travel as the set of passing item IDs. The
`retrievalLimit` cap therefore applies to the admissible population, and the
chunk KNN top-k is final. The chunk FTS leg's token-precision rule can
still suppress an admissible chunk, so that leg walks its uncapped ranked list
k at a time until k slots fill or the list runs out, as the item lexical leg
caps after filtering. A slot is one hit, in rank order, that is either
admitted as a new envelope or already present as a chunk folded from an item
hit (deduplicated, not re-emitted). Suppressed hits take no slot, so the leg
adds at most k new envelopes, fewer when some of the top hits are already
present.

The exception is `--after`/`--before` with no author, poster or pair filter.
No EXISTS is added, so the span-overlap fetch is capped at `retrievalLimit`
and admission runs afterward. A chunk that straddles a window bound and has no
admitted constituent takes one of the capped fetch's rows and is then
suppressed, so the leg can retain fewer than `retrievalLimit` direct chunk
envelopes. This is the §4 item 4 pgvector pathology, scoped to straddling
chunks. A chunk wholly inside the window always admits, and item-leg hits
still fold into their chunks through the chunkify fold (foldItemHits).
Admission is a pure function of the cursor-frozen filter, which includes the
poster set resolved
on the first page; continuation pages admit by that frozen set and never
re-resolve, so a rename mid-chain changes no page and SR-5.4 page invariance
holds. **[source]** query_chunk.go file header ("Filter admission (SR-5.2)",
"Filter-first retrieval"), store/chunks.go ConstituentFilter, poster_filter.go
(b.x4h).

---

## 2. What the cap costs, per mode

Measured against the standard eval fixture: 936 ingested messages, fake
embedder, chunks drained. After chunk folding the full-corpus ranked
population is **163 envelopes**. Commands in the appendix.

### Browse — no quality issue

Browse order is `timestamp DESC, id DESC`; depth doesn't affect ordering, and
`total_matching` already reports the true population (b.b81). The cap is
purely a delivery budget; its exhaustion is announced truthfully on every
mode by the `more_beyond_budget` boolean (b.rgh — the 186→100 enumeration repro
lives in b.h7s). The exact remaining/total count on ranked modes remains this
document's open territory (b.wxp). Nothing new here.

### Lexical — bites only on broad queries; recoverable

Pure lexical is AND-token BM25. Precise-token queries — the mode's purpose —
usually match far fewer than 101 items: `"pizza"` matches 4 envelopes on the
eval corpus **[measured]**. A broad token can exceed the cap: `"the"` matches
137, so a default chain delivers 100 and ranks 102–137 (BM25 scores decaying
smoothly 0.057 → 0.022) are unreachable *within that chain* **[measured]**.

"Permanently unreachable" overstates it: BM25 head-stability means re-issuing
with a larger `--max-total` (which has no upper bound, **[source]**
cmd/recall/query.go) extends the same ranking's tail. The rank-102 lexical
item is by construction a *weaker* BM25 match than the 101 above it, so what's
lost is genuinely the tail, not misplaced gold. Combined with b.rgh's
"there are more" signal, lexical needs no structural change.

### Semantic — the cap is the *only* line, and it's arbitrary

KNN assigns every filtered item a distance, so the semantic "matching
population" is the **entire filtered corpus** — there is no intrinsic notion
of "matches" vs "non-matches" (b.rgh's cost-honesty section already noted
this). The 101 cap is therefore the only relevance line the mode draws, and it
is drawn by count, not by quality.

On the eval corpus this is benign: for `"dog training"` the scores at ranks
100+ sit at −1.388…−1.431 ≈ −√2, i.e. the *orthogonal-vector noise floor* of
the fake embedder — the cap was cutting pure noise, not gold **[measured]**.
But that is a property of this small corpus, not of the design: on a deep
corpus where 150+ items genuinely relate to the query (a year of #dev-help on
one recurring topic), ranks 102–150 are real signal cut by an arbitrary count.
Head-stability again means a raised `--max-total` recovers them faithfully.

### Hybrid — the cap shapes the head, not just the tail

Two distinct mechanisms, one structural and one measured:

1. **Structural (false consensus penalty):** RRF sums `1/(60+rank)` per leg
   (**[source]** internal/core/fusion.go:58). An item at lexical rank 102 and
   semantic rank 5 loses its lexical contribution entirely — it is
   indistinguishable from an item lexical has never heard of. The literature
   calls this out as RRF's window-boundary failure ("a true positive that
   lives at rank 80 in one list and rank 5 in the other will get half the
   score it deserves if your window is 50" — Big Data Boutique,
   <https://bigdataboutique.com/blog/reciprocal-rank-fusion-how-it-works-and-when-to-use-it>) **[lit]**.

2. **Measured (head instability across depths):** the same hybrid query,
   `"what did chris say about the deploy failure"`, run at leg depth 101
   (default) vs 2001 (`--max-total 2000`) produced top-10 lists sharing **zero
   common items** — and the deep head is visibly correct (the actual
   `#dev-help` deploy-failure and postmortem messages at ranks 1–2) while the
   shallow head is dominated by unrelated #food/#movies/#music items
   **[measured]** (appendix, experiment 3). Mechanism: hybrid's lexical leg is
   OR-token (**[source]** query_hybrid.go newHybridLegs), so a stopword-heavy
   natural-language query floods it with weak matches; at depth 101 the
   fusion sees only that noisy head and consensus-rewards items that match
   stopwords in both legs; at depth 2001 the legs are effectively complete
   and the true deploy items collect their full contributions.

   Caveats stated plainly: fake embedder, 936-message corpus, one query —
   this is directional evidence that leg depth materially changes hybrid head
   quality, not a production benchmark. Note it points the *opposite*
   direction from the recorded trio-pin dilution (deep legs pushed the
   conceptual-only trio member from ~8 to ~14, /tmp/hybrid-mode-analysis.md):
   depth can both dilute one query's head and repair another's. Depth is a
   real quality parameter for hybrid, currently welded to the caller's
   delivery budget.

Consequence of the welding: a caller who raises `--max-total` on hybrid to
"see more" silently gets a **different ranking**, not an extension — page 1 of
a `max-total=100` chain and page 1 of a `max-total=2000` chain for the same
query text can disagree entirely (each chain is internally consistent; SR-5.4
holds within each). No document currently warns about this.

---

## 3. How the rest of the world draws the line

Full citations inline; gathered 2026-09-20. **[lit]** throughout.

### Fixed top-k with a separate, explicit depth knob (the dominant pattern)

Every production system surveyed separates *page size* from *candidate depth*:

- **Elasticsearch kNN**: `k` vs `num_candidates` — "the kNN API first finds a
  `num_candidates` number of approximate neighbors per shard … selects the
  top `k`"; raising `num_candidates` is the documented recall knob.
  <https://www.elastic.co/docs/solutions/search/vector/knn>
- **Elasticsearch RRF retriever**: `rank_window_size` "determines the size of
  the individual result sets per query", must be ≥ `size`, default 10; "a
  higher value will improve result relevance at the cost of performance."
  <https://www.elastic.co/docs/reference/elasticsearch/rest-apis/retrievers/rrf-retriever>
- **Azure AI Search hybrid**: BM25-leg depth `maxTextRecallSize`, default
  **1,000**, max 10,000; vector-leg depth set per vector query.
  <https://learn.microsoft.com/en-us/azure/search/hybrid-search-how-to-query>
  (Note: an earlier internal write-up said default 50; current docs say 1,000.)
- **OpenSearch hybrid**: `pagination_depth` "defines the maximum number of
  search results that can be retrieved from each shard per subquery."
  <https://docs.opensearch.org/latest/vector-search/ai-search/hybrid-search/pagination/>
- **pgvector**: `hnsw.ef_search` (default 40) is the recall knob, not LIMIT;
  see also §4. <https://github.com/pgvector/pgvector>
- **FAISS**: `nprobe` / `efSearch` control how much of the index is explored
  before the top-k cut; k alone does not determine recall.
  <https://github.com/facebookresearch/faiss/wiki/Faster-search>

The lesson for recall: *leg/candidate depth as an explicit parameter, distinct
from both page size and delivery budget, defaulting to something modest and
tunable upward*, is the industry-standard shape. No surveyed system derives
fusion depth from a pagination budget.

### "There are more" over exact counts is also industry practice

Elasticsearch's `track_total_hits` defaults to 10,000: counts are exact up to
10k, then reported as `"gte"` — a deliberate lower-bound design because exact
counting disables the engine's skip-ahead optimizations
(<https://github.com/elastic/elasticsearch/pull/37466>,
<https://github.com/elastic/elasticsearch/issues/33028>). Deep paging is
capped (`index.max_result_window` = 10,000) and `search_after` recommended
(<https://www.elastic.co/docs/reference/elasticsearch/rest-apis/paginate-search-results>).
This directly supports the owner's "delivered N, there are more" call on
b.rgh: the biggest search engine in the industry made the same trade.

### Absolute score thresholds: documented, and documented to be treacherous

- **Dense/cosine scores are uncalibrated.** Contrastively-trained embedding
  scores "are difficult to interpret consistently across different queries";
  relying on "top-K or cosine-similarity cutoff is often insufficient" —
  Walmart's CIKM 2024 relevance-filtering paper, whose own fix requires a
  *query-dependent* mapping to probabilities before thresholding
  (<https://arxiv.org/abs/2408.04887>). Embedding anisotropy concentrates all
  scores in a narrow band (OpenAI ada-002's famous ~0.68 floor for unrelated
  text, <https://community.openai.com/t/why-cosine-similarity-between-embedding-vectors-is-always-above-68/661144>),
  so a threshold that separates signal from noise for one model/query is
  wrong for the next. Recall has an explicit model-upgrade path (SR-4.2), so
  any absolute threshold would silently invalidate on every model swap.
- **BM25 scores are not comparable across queries** (IDF- and length-
  dependent, unbounded) — even *the same query* can score differently in
  Elasticsearch across replicas due to deleted-doc statistics
  (<https://www.elastic.co/docs/solutions/search/full-text/search-relevance/consistent-scoring>).
  Elastic's own guidance for `min_score` is to min-max normalize per result
  set first — i.e., convert to a *relative* cutoff — and warns hybrid
  min_score "can discard relevant docs" whose leg-normalized score is low
  (<https://www.elastic.co/search-labs/blog/semantic-precision-minimum-score>).
- **Vendors that ship thresholds caveat them.** Qdrant's `score_threshold`
  guidance is conditional: use it "if you know the minimal acceptance score
  for your model" (<https://qdrant.tech/documentation/concepts/search/>).
  Weaviate's distance threshold: "the distance value depends on many factors,
  including the vectorization model … experiment with your data"
  (<https://docs.weaviate.io/weaviate/search/similarity>).
- **Practitioner failure reports:** fixed thresholds cause silent empty
  results as query length dilutes similarity
  (<https://github.com/coleam00/Archon/issues/689>), LangChain
  `similarity_score_threshold` retrievers returning nothing / sign confusion
  between distance and similarity stores
  (<https://github.com/langchain-ai/langchain/issues/12707>).

**Verdict for recall: an absolute score threshold is the one option the
evidence rules out.** Our two score sources (negated L2 distance from vec0,
negated BM25 from FTS5) are exactly the uncalibrated, mutually-incomparable
kinds the literature warns about, and SR-4.2 model upgrades would reset any
tuned constant.

### Relative cutoffs and dynamic k: promising, but needs score structure

- **Weaviate autocut** cuts at discontinuities ("jumps") in the sorted
  score/distance list; disabled by default; documented to work well "with
  relativeScoreFusion, which often results in natural clusters" and to be
  ineffective when the curve has no distinguishable jumps
  (<https://docs.weaviate.io/weaviate/api/graphql/additional-operators>,
  <https://forum.weaviate.io/t/is-autocut-effective-in-scoring-curves-where-the-jumps-are-indistinguishable/9636>).
- **Adaptive-k** (EMNLP 2025, <https://arxiv.org/abs/2506.08479>) picks k at
  the **largest gap** in the sorted similarity distribution — no tuning, no
  extra model calls, "up to 10× fewer tokens … still retrieves 70% of
  relevant passages." The strongest recent evidence that gap-based dynamic
  depth works for RAG consumers (which is exactly recall's consumer profile).
- Classic IR studied this as **ranked-list truncation** (Choppy, SIGIR 2020,
  <https://arxiv.org/pdf/2004.13012>; extreme-value-theory truncation,
  <https://arxiv.org/pdf/2010.09797>) — all supervised, needing labeled data
  recall does not have.
- **Where it fails for us today:** gap detection needs cluster structure in
  the scores. RRF fused scores are sums of `1/(60+r)` — a smooth hyperbolic
  decay with *no* natural gaps (our measured hybrid tail decays 0.033 →
  0.0013 with no discontinuity **[measured]**). A cutoff would have to run
  **per leg, pre-fusion** (on BM25 and distance scores, where real gaps can
  exist — the fake-embedder noise floor at −√2 is a vivid one) — precisely
  how Weaviate positions autocut relative to fusion. LLM-judge gating
  (Self-RAG <https://arxiv.org/abs/2310.11511>, CRAG
  <https://arxiv.org/abs/2401.15884>) solves a different problem (context
  admission, downstream of retrieval) and is the *caller's* prerogative in
  our architecture — the agent reading the results is already an LLM.

### Two-stage retrieve-then-rerank

The dominant RAG quality pattern is retrieve generously (~100) with fast
retrievers, then cross-encoder-rerank to a small k (sentence-transformers
<https://sbert.net/examples/applications/retrieve_rerank/README.html>, Cohere
<https://docs.cohere.com/page/rerank-demo>, Pinecone
<https://www.pinecone.io/learn/series/rag/rerankers/>). Notable: the industry
line-drawing instinct is **not** "threshold the retriever's scores" but
"over-fetch cheaply, spend quality effort on a small head." Recall's analogue
of the reranker is the consuming agent itself; recall's job is to make the
candidate pool it hands over not be artificially shallow. A cross-encoder
stage inside recall is out of scope (500–2000 ms latency, occasional
out-of-domain quality *loss* — see /tmp/hybrid-mode-analysis.md's sources).

---

## 4. The ANN question: is `maxTotal` even the real recall ceiling?

**No ANN index exists in recall — the semantic ceiling really is
`retrievalLimit`, i.e. `maxTotal`.** The vector store is sqlite-vec's `vec0`
virtual table (**[source]** internal/store/store.go, embeddings.go), and
sqlite-vec is **brute-force exact** KNN: the maintainer's tracking issue
states "`sqlite-vec` as of `v0.1.0` will be brute-force search only"; ANN
(IVF/HNSW/DiskANN) is planned but unshipped
(<https://github.com/asg017/sqlite-vec/issues/25>) **[lit]**. There is no
`ef_search`/`nprobe` analogue anywhere in our stack.

Decision-relevant consequences:

1. **A deeper `maxTotal` genuinely surfaces better candidates** — it is not
   re-slicing a fixed ANN result set. The scan computes an exact distance for
   every filtered embedding regardless of k; k only truncates the sorted
   output. Rank 102 by exact distance is truly the 102nd-nearest item, and
   deepening retrieves it faithfully.
2. **Deeper retrieval is nearly free at query time for the semantic leg.**
   The O(N) scan cost is already paid at any k; extra depth costs only
   sort/materialization of a longer result list. (Lexical depth costs a
   larger FTS `LIMIT`; hybrid additionally fuses longer legs — all trivial at
   personal-corpus scale.) The "cost bound" rationale for depth = maxTotal+1
   protects very little on the semantic leg today. This holds up to a depth of
   4096. Past that, KNNSearch pages (§1), and each further 4096 rows of depth
   costs one more scan over the candidates not yet returned.

   Envelope-counted depth (§1) adds rankings on a chunked store. When
   `maxTotal + 1` items already fold into `maxTotal + 1` envelopes, a query
   ranks once. Otherwise each doubling round re-ranks the item legs from
   state resolved once per query: the semantic leg reuses its one query
   embedding (SR-9) and candidate list, so a round is one more KNN over the
   visible candidates; the lexical leg issues one more FTS statement, or none
   on the pairs path, whose full ranked fetch is reused. Each round also takes
   one chunkify snapshot read. A query therefore takes at most about
   1 + log2(population / (`maxTotal` + 1)) rankings. When the fold reaches
   `maxTotal + 1` envelopes, the deepest ranking asked for less than twice the
   depth finally used. The cut-back to that depth reads nothing: it is served
   from the legs' caches and the deepest round's snapshot. On a chunked
   corpus a crowded head makes deepening routine rather than rare.
3. **One boundary caveat [source/measured]:** vec0 truncates at `k` *within*
   tie classes arbitrarily; the core re-sorts deterministically
   (similarity DESC, item-ID DESC, store/semantic.go:211) but only over the
   rows vec0 returned. Within one chain the frozen depth makes this
   invisible (same rows every page — SR-5.4 holds; every page also runs the
   same deepening rounds, §1), but two chains at
   different depths can disagree about *which* members of a tie class
   straddling the cap appear. Observed on the fake embedder, where the −√2
   noise floor is a giant tie class (appendix, experiment 2: rank-100 score
   differs between depth-101 and depth-2001 runs). Real embeddings rarely
   tie exactly, so this is an edge nuance, not a defect — but it refines the
   "head-stable" claim in the pagination_engine.go comment: head-stability
   holds up to tie handling at the cap boundary.
4. **If ANN ever lands** (sqlite-vec ships it, or the store grows an
   alternative), the recall ceiling moves from `maxTotal` to the ANN search
   parameter, and Elasticsearch/pgvector precedent says that parameter must
   be exposed and tuned independently of page size. A design that has already
   decoupled candidate depth from delivery budget (§5, option B) absorbs
   that change without another surgery; pgvector's filtered-query pathology
   (`ef_search` bounding candidates *before* the filter, returning fewer
   rows than LIMIT — fixed only in 0.8.0's iterative scans,
   <https://github.com/pgvector/pgvector>) is a preview of the coupling bugs
   to avoid.

---

## 5. Options and recommendation

### Option A — leave it alone; document the limit and lean on b.rgh + b.h7s

Nothing changes in the engine. b.rgh makes truncation honest ("delivered 100,
there are more"), b.h7s gives callers page-size control, `--max-total` is
already unbounded so a caller can deepen at will.

*Costs nothing; breaks nothing.* But it leaves two real defects: hybrid's
ranking quality stays welded to the caller's delivery budget (§2 — the
default-depth head was measurably wrong on a natural-language query), and
raising `--max-total` on hybrid silently *re-ranks* rather than extends,
which surprises callers and is documented nowhere. Acceptable only with that
warning written into docs/reference/surfaces.md.

### Option B — decouple candidate depth from delivery budget (recommended)

Set retrieval depth to a pure function of the frozen query that is *not* the
caller's budget: `retrievalDepth = max(DEPTH_FLOOR, maxTotal) + 1` with
`DEPTH_FLOOR` a service constant (start at 500; at our scale even the full
corpus is cheap, see §4.2). Because it remains a pure function of the
cursor-frozen normalized query, **SR-5.4 page-invariance holds by
construction and the cursor format does not change** — same argument the
current comment makes for maxTotal.

Effects: hybrid legs are effectively complete at personal-corpus scale, so
fused ranks converge to their deep-fusion values and stop depending on the
caller's budget (the §2 head-instability disappears for budgets ≤ the floor);
semantic/lexical tails up to the floor become reachable by pagination within
one chain, with `has_more` still truthful at the floor boundary. The
`maxTotal` quota keeps its *delivery* meaning untouched — b.rgh/b.h7s are
unaffected and compose cleanly.

*Costs:* larger in-memory pools per query (≈500 envelopes — trivial);
slightly larger FTS fetches; hybrid trio-pin re-check (deep fusion moved the
conceptual trio member once already; a deeper floor may move it again).
*What would settle it:* run the eval suite at `DEPTH_FLOOR ∈ {101, 250, 500,
full-corpus}` and compare grade rollups and the SR-10.4 trio pin — the
harness already exists, and `test/eval/cmd/loadstate` (added with this
research) makes ad-hoc depth probes one command.

> Update (2026-09-21, b.vo2): the batch harness gained a
> `-force-max-total N` override that pins `--max-total` onto every
> invocation, so the *graded* sweep (grade rollups per depth value) is now
> runnable — previously the planner, not the operator, chose `--max-total`,
> so only ad-hoc CLI probes were possible. See `test/eval/README.md`.

### Option C — relative score cutoff (autocut/largest-gap), per leg

Draw the line by score structure instead of count: cut each leg's list at the
largest gap / knee before fusing. Literature support is real (Adaptive-k,
Weaviate autocut), and it is the only principled answer to "semantic mode's
matching population is the whole corpus" — a gap cutoff would *define* the
semantic match set, which b.rgh's cost-honesty section flags as an open
definitional need.

*But:* it changes ranked-mode semantics (results can end before `maxTotal`
with `has_more=false` for a new reason), it must run per-leg (fused RRF
scores have no gaps — §3), it interacts with the frozen-cursor requirement
(the cut point must be recomputed identically per page — it is a pure
function of the frozen query, so this works, but it is one more invariant),
and its failure mode (no natural cluster → arbitrary cut) is exactly the
Weaviate forum caveat. **Not now.** Revisit only with labeled evidence that
the noise tail hurts a real consumer, and after B provides the depth to cut
from.

### Option D — absolute score thresholds

Ruled out by the evidence in §3: uncalibrated cosine/L2, per-query BM25
scales, and SR-4.2 model upgrades resetting any tuned constant. Every vendor
that ships one caveats it into near-uselessness for our setup. Listed only
for completeness.

### Recommendation

**B, then documentation, and nothing else yet.** Concretely: (1) adopt the
depth floor with an eval-suite sweep to pick the constant and re-pin the trio
test if needed; (2) document, in surfaces.md and the pagination_engine.go
comment block, that hybrid ranking depends on retrieval depth and what the
floor guarantees; (3) leave thresholds and dynamic-k out until a measured
quality failure demands them — the honest reading of both our measurements
and the literature is that recall's line-drawing problem is 90% "the depth
constant is doing a second job it was never hired for" and only 10% "we need
a smarter cutoff." For lexical and semantic alone, Option A would genuinely
suffice (head-stable, caller-recoverable, b.rgh makes it honest); it is
hybrid that makes B worth its small cost.

---

## Appendix: experiments (2026-09-20, commit 6135f7a)

Fixture: standard eval corpus loaded via the new helper
(`test/eval/cmd/loadstate`), fake embedder, chunks drained; `recall` built
from clean main. `$S` is a scratch dir.

```
go run ./test/eval/cmd/loadstate -state-dir $S/probe-state
# → ingested 936 messages (skipped: 20 DM, 0 subtype), embedded 936 rows
go build -o $S/recall ./cmd/recall
export RECALL_EMBEDDER=fake RECALL_FAKE_CONCEPT_TABLE=$PWD/test/eval/concepts/concepts.json
```

Pagination driver (`paginate.py`): issues the fresh query, then cursor-only
continuations until no cursor, counting results and recording scores.

**Experiment 1 — default chains stop at 100 with candidates remaining:**

```
== semantic 'dog training' defaults ==            delivered=100 pages=2 final_has_more=False
== semantic 'dog training' --max-total 2000 ==    delivered=163 pages=4 final_has_more=False
== hybrid 'pizza dough recipe' defaults ==        delivered=100 pages=2 final_has_more=False
== hybrid 'pizza dough recipe' --max-total 2000 == delivered=163 pages=4 final_has_more=False
== lexical 'pizza' (any max-total) ==             delivered=4   pages=1 final_has_more=False
== lexical 'the' --max-total 5000 ==              delivered=137 pages=3 final_has_more=False
```

The full-corpus ranked population is 163 envelopes (936 items after chunk
folding); browse `total_matching` reports 936 items. Default ranked chains
deliver 100 and assert completion — the b.rgh defect, reconfirmed.

**Experiment 2 — semantic tail is noise on this corpus; tie-class boundary:**

```
semantic 'dog training' defaults:      rank1=-0.0010 rank50=-1.1694 rank100=-1.4142
semantic 'dog training' max-total 2000: rank1=-0.0010 rank50=-1.1694 rank100=-1.3880
                                        rank101=-1.3888 rank102=-1.3890 last=-1.4307
```

Scores are negated L2 distance; −1.4142 = −√2 = orthogonal (zero-signal) under
the fake embedder. Head identical across depths (head-stable); rank-100
differs because the noise floor is a tie class truncated arbitrarily by vec0
at the cap (§4.3).

**Experiment 3 — hybrid head instability across depths:**

`--mode hybrid --k 10 "what did chris say about the deploy failure"`:

| | depth 101 (default) | depth 2001 (`--max-total 2000`) |
|---|---|---|
| rank 1 | +0.0681, #food ("pulling the…") | +0.0301, **#dev-help ("prod dep…")** |
| rank 2 | +0.0660, #movies | +0.0290, **#dev-help ("postmort…")** |
| top-10 overlap | — | **0 common items** |

Same fused-score smooth decay both runs (no gaps for autocut-style cutoffs:
0.033 → 0.0013 over 163 ranks). Lexical `'the'` tail: 0.0787 (rank 1) →
0.0570 (rank 102) → 0.0217 (rank 137), also smooth.

## Related tickets

- **b.rgh** — truthful truncation reporting (reversal of cap-without-count);
  owns the "delivered N, there are more" contract this doc assumes.
- **b.h7s** — caller-chosen page size, default 25; owns budget ownership.
- The idea bee filed from this document tracks Option B (depth decoupling)
  and the deferred exact-remaining-count question.
