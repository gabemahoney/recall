# Retrieval depth and quality cutoffs

Message search uses an envelope-counted retrieval target, deterministic
ranking and a caller-controlled delivery budget. This document explains the
ranking depth, chunk score merging and quality limits. Topic search has its
own [leg depth, fusion and boundary-tie rules](topics.md#25-internal-semantic-and-hybrid-search).
Caller-visible pagination is defined in the
[shared pagination contract](../reference/surfaces.md#shared-pagination-contract).

<a id="1-why-101-today"></a>

## 1. Envelope-counted retrieval depth

### Pagination and the probe

Pagination is stateless: the cursor carries the normalized query, delivery
count and keyset boundary. For an unchanged store, each page must recompute
the same candidate pool and total order before keyset-slicing it, so results
neither repeat nor disappear between pages (SR-5.4). Retrieval depth must
therefore be a deterministic function of the cursor-frozen query. Hybrid
makes this especially important because its fused order depends on leg depth.

`QueryPage` derives a retrieval target of `max_total + 1`, with a default
`max_total` of 100. The extra envelope probes for results beyond the delivery
budget. `max_total` controls cumulative delivery; page size `k` controls the
number returned on one page. Reusing the budget to derive the retrieval
target bounds retrieval work without adding a separate depth parameter.

**The default target of 101 envelopes is not an upper bound on the fusion
pool or the final list before pagination.** Hybrid retains the full union
of both item legs, and direct chunk legs can add more envelopes after the
item fold. The delivery budget still caps what the chain emits. The
semantic leg also computes distances over the filtered embedding population,
and lexical pair filtering can read the full ranked match set before
retaining its hits; the target does not bound all rows examined.

The addition saturates at `math.MaxInt`. At that budget the target equals
`max_total`, with no extra probe slot. The budget cannot bind a realizable
matching population of that size, so it does not require a beyond-budget
signal. Both CLI `--max-total` and MCP `max_total` accept values through the
signed 64-bit maximum; neither imposes a smaller service maximum.

### Item-leg deepening and folding

Ranked item legs produce items, while callers receive envelopes: several
matching items can fold into one chunk. Stopping at the first target-sized
item list could spend delivery and probe slots on constituents of a chunk
already represented. `foldItemHits` therefore uses:

> the smallest item-leg depth at least as large as the target whose hits
> fold into the target number of envelopes, or the legs' whole population
> when no depth is sufficient.

It starts at the target, doubles depth while the fold is short and the legs
have more, then binary-searches back to the smallest sufficient depth.
Counting and the final fold use the deepest round's chunkify snapshot,
keeping constituent membership consistent (SR-2.3). Cached shallower rankings
make the binary search read nothing from the store.

For lexical and semantic item legs, a shallower ranking is a prefix of the
deepest ranking, subject to the KNN boundary-tie limitation below. Hybrid
re-fuses shallower prefixes of its two legs, so their fused union is a subset
of the deeper union but need not be a prefix in fused order. Each hybrid
ranking retains that full union without a fused-item cap before folding.
Both legs deepen together, and hybrid is exhausted only when both have
returned their whole populations. Fold counts grow monotonically with depth;
the deepest snapshot covers every shallower hit.

The deterministic minimum-depth rule makes depth independent of the doubling
schedule, subject to KNN tie selection. Every page runs the same depth
selection for its frozen query. Without chunk crowding the starting depth
already suffices.

### Single-shot queries

Single-shot `core.Query` uses its validated `k` (default 25) as the starting
depth and envelope target. The same deepening rule prevents chunk folding
from consuming result slots while other matching envelopes remain. Direct
chunk legs use the starting depth, independently of item-leg deepening.
After chunk merging, sorting, optional recency decay and chunk-versus-item
deduplication, the final list is capped at `k` envelopes.

CLI and MCP use `QueryPage`. Single-shot callers include testkit query
runners and the eval `score-probe`; their envelope count and ranking must
follow the same folding and score contracts.

### Chunk score merging

Direct chunk FTS and KNN legs run after item hits have folded. Their depth
is the starting target (`max_total + 1` for pagination, `k` for single-shot),
since each chunk hit already represents one envelope. They do not deepen
with the item legs. The semantic item and chunk legs share one query
embedding (SR-9).

When a direct hit identifies an already-folded chunk, its score MAX-merges
into that envelope while preserving its `matched_constituents` and other
metadata. A weaker direct score leaves the existing score intact. New chunks
retain the direct legs' admission and matched-constituent rules.

Lexical and semantic modes compare scores on their respective mode's scale.
Hybrid independently RRF-fuses the direct chunk lexical and semantic union,
then MAX-merges that chunk RRF score with the folded item RRF score. Raw BM25
and KNN scores never enter the hybrid envelope pool. The canonical score
meanings and ranges are in the
[score field convention](../reference/surfaces.md#score-field-convention).

The merged list is sorted, receives recency decay when requested, and is
deduplicated against constituent singletons before pagination or the
single-shot cap. Ordering follows the resulting score, so a stronger direct
chunk score can move the chunk ahead of a singleton.

## 2. Filtering and KNN bounds

### Item legs

Both item legs rank an already-filtered population. Semantic candidate IDs
enter KNN as a `row_key` pre-filter (SR-5.2). Lexical pair predicates are
evaluated in Go on an uncapped ranked fetch, then the retained hits are
capped. A one-ID candidate set is constrained just like a larger set.

Candidate IDs without a vec0 row under the active model are removed inside
the KNN statement, and the embedded remainder is ranked. If none remains,
the search returns no hits; it never widens to unconstrained KNN. This avoids
sqlite-vec v0.1.6's TEXT-primary-key behavior in which one missing IN-set key
makes the whole KNN return no rows.

The membership check uses vec0's internal `embeddings_rowids` shadow table
and its `id` column. `TestVec0RowidsShadowTableMirrorsRowKeys` in
`internal/store/vec_test.go` pins the mapping, table and column assumptions;
the [Topic vector-space layout pins](topics.md#vector-space) cover their
own layout assumptions. The column is table-qualified so a renamed column
fails explicitly instead of binding to `json_each.id`. A sqlite-vec upgrade
must preserve or rework these assumptions.

vec0 v0.1.6 allows at most 4096 results per KNN statement. `KNNSearch` first
cuts the requested depth to the candidate-set size. If still above 4096, it
reads successive batches of at most 4096, excluding already-returned keys
from later candidate sets. Together they return the exact top-k in distance
order without duplicates. `vec0MaxK` must track the pinned dependency.

An empty or nil candidate set reads nothing. Only explicit
`KNNQuery.Unconstrained` intent, used by store tests and no query path,
permits a search with no IN-set. Unconstrained search cannot page this way,
so a requested k above 4096 is an error.

### Direct chunk legs

Chunk FTS and KNN push source, scope and time-span overlap into SQL. With an
author, poster or pair filter, they also require one constituent to pass
all active filters together. Poster membership uses the resolved poster set;
a set matching no poster admits no chunk. Pair predicates travel as passing
item IDs because their evaluation is in Go.

The chunk KNN top-k therefore ranks admissible chunks. Chunk FTS can still
suppress an admissible chunk when its passing constituents do not token-match.
With these constituent filters it walks an uncapped ranked list, hydrating
in batches until the target number of slots fills or the list ends. A slot
is either a newly admitted chunk or an already-folded chunk whose score
MAX-merges; suppressed hits consume no slot. This preserves rank order and
adds at most the target number of new envelopes.

With only `--after`/`--before` and no constituent or visibility restriction,
the capped fetch uses span overlap, then constituent admission runs afterward.
A chunk straddling a window boundary can consume a slot and then be suppressed
if none of its relevant constituents passes. A chunk wholly inside the
window admits. This can leave fewer direct chunk envelopes than their target;
item-leg hits still fold through their normal path.

Visibility restricts candidates before ranking and also applies to hydration;
its canonical rules are in
[read-path visibility](read-path-visibility.md#the-visible-set). Poster
admission uses the set frozen on page one, so continuation pages do not
re-resolve names. A poster rename cannot change that chain's filter.

## 3. Quality and cost limitations

Retrieval targets are counts, not relevance thresholds. Message search has
no absolute score cutoff, relative-gap cutoff or separate reranking stage.
The budget and retrieval target determine how much of a ranking is reachable.

- **Browse** orders by timestamp and ID; its budget limits delivery and its
  `total_matching` describes the true matching population.
- **Lexical** item search uses AND-token BM25. Without recency decay, deeper
  item retrieval extends its ranked tail. A folded chunk scores as its best
  constituent before direct-score merging, so reaching the envelope target
  does not hide a stronger item-derived envelope below that depth.
- **Semantic** ranks the entire filtered embedded population by exact L2
  distance; there is no intrinsic binary distinction between a match and a
  non-match. Without decay, deeper retrieval extends the nearest-neighbor
  tail, subject to boundary ties.
- **Hybrid** uses OR-token lexical retrieval and semantic retrieval, then
  RRF with a contribution of `1 / (60 + rank)` from each leg containing a hit.
  Missing a hit beyond one leg's depth removes that leg's contribution.
  Increasing `max_total` can therefore change the first page's fused order,
  not just extend its tail. Each frozen chain remains internally consistent.
- **Recency decay** re-scores after retrieval and folding. A recent item left
  below the retrieval depth can outrank a retained item after decay, so
  head stability does not hold with decay enabled.

vec0 performs exact brute-force KNN over the constrained embedding population;
there is no ANN search parameter. A scan computes distances regardless of k,
but greater depth retains and materializes more rows. Depth above 4096 incurs
additional scans over remaining candidates. Chunk crowding also adds item-leg
ranking rounds: each doubling round can repeat KNN and FTS work and reads a
chunkify snapshot. Candidate lists and the single query embedding are reused;
the lexical pair-filter path reuses its uncapped fetch. The binary cut-back
uses cached legs and the deepest snapshot.

vec0 may truncate arbitrarily within a distance tie at the KNN boundary.
Core sorts returned hits deterministically by score and ID, but cannot sort
tied rows that vec0 omitted. Different-depth chains can therefore select
different members of a boundary tie. Repeating the same frozen depth and
deepening schedule preserves page invariance on an unchanged store.

The regression coverage includes
`TestFoldItemHits_DepthIsTheMinimalSufficientOne` in `item_legs_test.go`,
chunked pagination boundaries in `more_beyond_budget_test.go`, single-shot
caps and chunk score merges in `query_chunk_scores_test.go`, and
`TestRunEntry_ChunkFoldingDoesNotSpendResultSlots` in
`testkit/queryrunner_test.go`. These pin envelope delivery, score-scale
separation, metadata preservation, decay and deduplication.
