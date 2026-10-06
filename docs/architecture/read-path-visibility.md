# Read-path visibility

Scope: the visibility decision every core message read, annotate and
status takes, where it is enforced, and the rules it holds on each
path. The decision is
defined in [`internal/core`](../../internal/core/visibility.go); the
store-level restriction it converts to is in
[`internal/store`](../../internal/store/visibility.go). Who the caller
is, and how a caller's visible set is computed, are not covered here.

The deployment modes, the enforcement latch and the access gate's
refusal order are in
[ingester.md §1i](ingester.md#1i-deployment-modes-the-latch-and-the-refusal-order)
and are not repeated here.

---

## 1. The decision

A visibility decision (`core.Visibility`) is one of two things:

- **Open** (`core.OpenVisibility`): every row is visible. Open is an
  explicit choice; there is no implicit see-everything default.
- **Restricted** (`core.RestrictedVisibility`): only the rows of a set
  of conversations are visible. A conversation is keyed by
  (source, scope): for a connector item, the instance name and the
  conversation's native ID; for legacy and corpus items, their existing
  source and scope. An empty set is a valid decision that sees nothing.
  A key with an empty scope matches nothing, and an item with no scope
  belongs to no conversation, so a restricted decision never sees it.

The zero value is "no decision". It is never read as open.

A decision carries no deployment state and the deployment carries no
decision. They are separate inputs to a read.

## 2. Fail closed

`core.Query`, `core.QueryPage`, `core.QueryPageStateDir`,
`core.Annotate` and `core.AnnotateStateDir` take the decision as a
required parameter, as does the operator forget path
(`serve.ForgetSlackChannel`). Given no decision, each returns
`*core.MissingVisibilityError` (which unwraps to
`core.ErrVisibilityMissing`) and reads no data. Its text is fixed and
carries no message-derived data and no conversation identifier. It is
not an access refusal: it does not unwrap to `core.ErrAccessRefused`.

`core.Status` also takes the decision as a required parameter, but
status always answers, so a missing decision is never an error there.
Status treats it like a restricted decision and withholds its
message-derived numbers (§9). It is never read as open.

## 3. Check order

On every query and annotate entry point:

1. The access gate runs first
   ([ingester.md §1i, The refusal order](ingester.md#the-refusal-order)).
2. The missing-decision check runs right after it.
3. Everything else follows. On query: request validation, cursor
   decode, the availability gate, opening the store and any data read.
   On annotate: the ingest gate, request validation, reference
   resolution and the write.

`QueryPageStateDir` and `AnnotateStateDir` run both checks before they
open the store, so a refused call creates no database.
`QueryPageStateDir` and `CheckQueryAccessStateDir` may open an existing
database after a caller refusal, only to write the refused fresh
query's `query_log` row while the query log is on; they never create
one, and read no message data. A refusing
deployment returns its access refusal whatever decision is passed. An
open decision never bypasses the access gate; it only decides which
rows a read that passed the gate may see.

The operator forget path has no access gate. Its decision is checked
before argument validation and before the store is opened.

## 4. One enforcement point

Visibility is enforced in core and in store query construction, and
nowhere else. Core converts the decision at each entry point, through the one
conversion (`Visibility.StoreRestriction`), and passes the
resulting `store.ConversationRestriction` to every store call on the
read path.

Surface bindings only choose which decision to pass: the serve query,
annotate and status closures behind both MCP transports, the CLI
`query`, `annotate` and `status` commands, the operator forget command
and the eval `score-probe` tool. Each has one seam where the decision
is chosen, alongside any deployment option, and none computes
visibility. Every one of them passes the explicit open decision today,
so user-visible behaviour is the same as without the decision. The
stdio MCP transport is a bridge that forwards every tool call to the
serve process, so it reaches the same serve closures and holds no
visibility logic. Both surfaces reach the same core entry points, as
[Surface parity](engineering-best-practices.md#surface-parity)
requires.

## 5. The store restriction

`store.ConversationRestriction` holds these invariants on every store
primitive that accepts it:

- **Zero value is unrestricted.** Non-caller paths (the workers, gap
  repair, backfill, propagate, ingest, the upgrade engine) never set it
  and read every row. Unrestricted adds no SQL text and no bind
  parameter, so their statements are unchanged.
- **Restricted-ness is explicit.** It is set by
  `store.RestrictToConversations` and never inferred from the set's
  size. A restricted value with an empty set matches nothing; it never
  means "no restriction".
- **Unscoped rows never match.** A key with an empty scope is dropped,
  and a row whose scope is NULL never matches a restricted value.
- **Core never relies on the zero value.** Every store call on a core
  read path receives the value `StoreRestriction` produced. The open
  decision converts through the explicit `store.Unrestricted`
  constructor, not by omission.

The restriction is one SQL predicate on the row's (source, scope) pair,
bound as a single parameter whatever the set size, so a large set stays
within SQLite's bind-parameter limit and the planner can use the
(source, scope) indexes.

## 6. Item-leg rules

These hold on browse, lexical, semantic and hybrid:

- **Restriction before ranking.** The restriction is part of the same
  query that selects candidates: the browse list and its count share
  one filter construction; the lexical search applies it in the same
  statement as the full-text match; the semantic leg's candidate
  population (`filteredItems`) is restricted before the KNN; hybrid
  passes it to both legs, so fusion never sees an invisible item.
- **Counts are visible-only.** `k`, `max_total`, `has_more`,
  `more_beyond_budget` and `total_matching` count visible results
  only. An invisible match never takes a slot or sets a flag.
- **An empty restriction never widens.** An empty visible population
  returns nothing on every leg. In the semantic leg it short-circuits
  before any embed call or vector read. At the store, a KNN with an
  empty candidate set returns no hits and reads nothing; an
  unconstrained KNN needs the separate, explicit `Unconstrained`
  intent, which no query path sets.
- **Invisible looks nonexistent.** A filter that names an invisible
  conversation, or that selects only invisible messages, returns a page
  byte-identical to the page for a nonexistent conversation.
- **Paging and budget rules hold within the visible population.** KNN
  pages past the vector index's per-statement limit (4096) within the
  visible candidates (b.e4t). Unembedded visible candidates are dropped
  without blanking the rest (b.xtx). `max_total` at the max int
  delivers the whole visible population and ends with
  `more_beyond_budget` false (b.im2).

The operator forget path applies the restriction to its enumeration of
the channel's items, so a channel outside a restricted set behaves
exactly like a nonexistent channel: nothing is forgotten and the
high-water mark is untouched.

## 7. Chunk-leg rules

These hold on the chunkify fold (the item legs' hits folded into chunk
envelopes) and on the two direct chunk legs (chunk lexical and chunk
semantic):

- **A chunk is visible if and only if its conversation is.** The
  restriction is applied to the chunk row's own (source, scope) and,
  separately, to every item hydrated for it. A chunk's constituents
  share its conversation, so on a correct store the two agree; both
  are applied so visibility never rests on that alone.
- **Nothing from an invisible conversation is returned.** No chunk
  text, topic summary, constituent or hydrated neighbour from an
  invisible conversation reaches an envelope, on every chunk read:
  the chunkify snapshot (`ReadChunkifySnapshot`), the direct-leg
  snapshot (`ReadDirectChunkSnapshot`, whose annotations are read for
  visible items only) and the chunk-row lookup (`ChunksByIDsWithin`).
  An invisible chunk ID is absent from the lookup exactly as a
  nonexistent ID is, even when it is passed directly.
- **A corrupt store never leaks.** If a visible chunk names a
  constituent in an invisible conversation, item hydration does not
  return that item. What happens next depends on the path:
  - The chunkify fold (`chunkifyEnvelopes`) fails the read with the
    "chunk N constituent M missing from hydration set" error. The error
    carries internal row IDs only: no text and no conversation
    identifier.
  - The direct chunk legs drop the chunk silently, with no error and no
    envelope. The lexical leg does not count it against its `k` slots,
    so the next ranked hit can take the slot. The semantic leg has
    already spent one of its KNN `k` on it, so that leg returns one
    fewer chunk.
- **Restriction before ranking.** The chunk lexical leg applies the
  restriction in the same statement as the full-text match, before
  ranking and `LIMIT`. The chunk semantic leg restricts its candidate
  population (`ListChunkIDs`) before the KNN top-k, and pages past the
  vector index's per-statement limit within the visible candidates. An
  invisible chunk never takes a rank, a `LIMIT` slot or one of the
  leg's `k` slots, so the item-leg counting rules (§6) hold across both
  chunk legs. A restricted decision alone does not switch the lexical
  leg from its capped fetch to its uncapped walk; only `--author` or a
  `--filter` pair does.
- **Per-constituent admission.** Under a restricted decision the
  constituent filter (`store.ConstituentFilter`) is always built and
  carries the restriction, checked per constituent and ANDed with the
  author, source, scope, time and `ItemIDs` predicates. Under the open
  decision it is built only for `--author` or a `--filter` pair, and
  adds no SQL otherwise.
- **An empty ID set never means "no filter".** A present but empty
  `ConstituentFilter.ItemIDs` admits no chunk; the store returns
  nothing without querying. Only a nil `ItemIDs` means no ID predicate.
- **An empty restriction never widens.** A restricted-empty decision
  yields no chunk candidates on either leg; the semantic leg returns
  before any vector read.

`max_total` at the max int delivers the whole visible population on the
chunk legs too. On a chunked store, semantic and hybrid can
under-deliver when `max_total` is near the result count, and can report
`more_beyond_budget` false when more remains. That is a budget bug
unrelated to visibility (b.vwm).

## 8. Annotate

Annotate is the one caller write, and it reads to find its target, so
it takes the decision too. Under a restricted or empty decision:

- **Invisible looks nonexistent.** Annotating an item outside the
  visible set, by internal ID or by (source, external ID), returns the
  same reference-form-specific typed not-found as a nonexistent item,
  with byte-identical text. The text echoes only the reference the
  caller passed.
- **The check is inside the write transaction.** The restriction is
  applied by the existence probe that opens the write transaction
  (`AttachAnnotationsWithin`), ahead of every insert, so the visibility
  check and the write see one snapshot. The external-ID resolution
  (`LookupItemByExternalIDWithin`) also applies it, before the
  transaction; the in-transaction probe re-checks for both reference
  forms, so it is the enforcement point.
- **Nothing is written.** A not-found annotate inserts no tag or entry
  row.

Under the open decision the probe and the lookup add no SQL, and every
result and error text is unchanged. The unrestricted
`AttachAnnotations` (test setup only) and `LookupItemByExternalID`
(workers, propagate, ingest) remain for non-caller paths and read every
row.

## 9. Status

Status reports state, not messages. Its only message-derived numbers
are the upgrade re-embed done and total counts.

- **Open** is exactly the provider's status, with the deployment's
  mode and config problem when a deployment is passed.
- **Restricted, empty or missing** withholds those counts. The upgrade
  block keeps `in_progress` and reports done and total as 0, so the key
  set is unchanged. A query or ingest reason derived from the upgrade
  collapses to the bare `upgrade in progress`. Other reasons are
  unchanged.
- **Under every decision**, the deployment's mode and config problem,
  the supervisor block and connector health pass through unchanged.
  None of them is message-derived.
- **Status always answers.** No decision makes it fail or refuse.

The provider's status is never mutated; the withholding works on a
copy. Caller-scoped status rows are not covered here. The query
refusal and annotate ingest-refusal texts still carry the upgrade done
and total counts under every decision; withholding them there is
caller-scoped status work and is not covered here (§10).

## 10. Error text

No caller-reachable error on a read path, annotate or the forget path
carries message-derived data (item text, metadata, author) or the
source or scope of a conversation the caller cannot see. An error may
echo caller input (such as the reference in annotate's not-found) only
where its text is identical for an invisible and a nonexistent item.

Every error constructed or wrapped on the query, chunk, annotate,
status and forget paths in core, store and serve was audited against
this rule, and, with the one known exception below, none breaks it:

- the access refusals are fixed config or caller texts;
- the fail-closed error is fixed text and does not wrap them;
- validation and cursor errors echo only caller input;
- not-found texts are built from the caller's reference, never from a
  row;
- the chunkify hydration error (§7) carries internal row IDs of a
  visible chunk only, and is the same for a missing and an invisible
  constituent;
- store errors are fixed texts or wrap the operation name and an
  underlying error, never row data.

The one known exception: the query refusal and annotate
ingest-refusal texts still carry the upgrade done and total counts
under every decision. Those counts are message-derived and status
withholds them (§9); withholding them in these texts is caller-scoped
status work and is not covered here.

## 11. Cursors

Cursors carry no visibility (SR-12.5). A decision holds no caller
identity and is never serialised: `Visibility.MarshalJSON` always
returns an error. A resumed page is evaluated under the decision passed
with that call, whoever presents the cursor.

## 12. Inventory

### Paths that take a decision

| Path | Where enforced | State |
|------|----------------|-------|
| `QueryPage` / `QueryPageStateDir`, browse total (`browseNoPairsTotal` → `store.CountItems`) | `ListFilter.Conversations` in the count's WHERE | Enforced |
| `Query` → `browseQueryWithTotal` → `ListItems` | `ListFilter.Conversations` in the list's WHERE, before LIMIT | Enforced |
| Lexical (`queryLexicalImpl` → `LexicalSearch` / `LexicalSearchAny`) | Same statement as the full-text match | Enforced |
| Semantic (`filteredItems` → `ListItems` → `SemanticSearch` → `KNNSearch`) | Candidate population in `ListItems`; empty candidates never unconstrained in `KNNSearch` | Enforced |
| Hybrid (`queryHybrid`) | Both legs, as above | Enforced |
| Chunkify (`chunkifyEnvelopes` → `ReadChunkifySnapshot`) | Chunk lookup on the chunk's (source, scope); item hydration on each item's | Enforced |
| Chunk lexical leg (`chunkConstituentFilter`, `appendChunkLexicalHits` → `LexicalSearchChunks` → `ChunksByIDsWithin` → `ReadDirectChunkSnapshot`) | Same statement as the full-text match, before `LIMIT`; per constituent in `ConstituentFilter`; every hydration read | Enforced |
| Chunk semantic leg (`appendChunkSemanticHits` → `ListChunkIDs` → `SemanticSearchChunks` → `ChunksByIDsWithin` → `ReadDirectChunkSnapshot`) | Candidate population in `ListChunkIDs`, before the KNN top-k; per constituent in `ConstituentFilter`; every hydration read | Enforced |
| `Annotate` / `AnnotateStateDir` → `resolveItemRef` → `LookupItemByExternalIDWithin`, then `AttachAnnotationsWithin` | Existence probe inside the write transaction; external-ID lookup in the same statement | Enforced |
| `Status` upgrade counts | `core.Status` withholds them unless the decision is open | Enforced |
| MCP query, annotate and status (serve closures, both transports) and CLI `query`, `annotate`, `status` | Pass open; core enforces | Enforced in core |
| Operator forget (`recall ingest slack forget` → `serve.ForgetSlackChannel` → `ListItemIdentifiersBySourceScopeWithin`) | Enumeration WHERE | Enforced; command passes open |
| Eval `score-probe` (`core.Query`) | Passes open | Enforced in core |

The stdio MCP bridge reaches the same serve closures (§4).

### Paths that deliberately take no decision

These paths are not caller reads, or return no message-derived data, so
they take no decision and read through the unrestricted zero value:

- the workers (embed, chunk), gap repair, backfill, propagate, ingest
  and the upgrade engine;
- the connector cycle's `ConnectorCore` and `ConnectorInstance`
  operations;
- the deployment resolver (`ResolveDeployment` /
  `ResolveDeploymentStateDir`) and the read-only instance-data probe
  (`InstanceDataStateDir`);
- the enforcement latch reads;
- status connector health;
- `store.ItemExistsByID`, whose only callers are tests;
- `store.ChunksByIDs`, `store.ChunksForItems` and `store.ItemsByIDs`,
  whose only callers are tests (the query path uses
  `ChunksByIDsWithin` and the two restricted snapshot readers);
- the write-only `query_log` and `invocation_log` tables, which no
  read path returns;
- the poster reads (`PosterList` / `PosterListStateDir`, `PosterGet` /
  `PosterGetStateDir` and `PosterLookup` / `PosterLookupStateDir`, behind
  `recall poster list|get|lookup` and `recall_poster_list|get|lookup`),
  which return no message-derived data and are
  open to every caller by design: they take no caller and no decision (see
  [Poster records](../reference/surfaces.md#poster-records)).

## 13. How it is verified

- **`internal/core/visibility_test.go`** holds the read path ×
  decision table: every path above under the open, restricted and
  empty decisions, and the missing decision's fail-closed place in the
  check order, on the item legs, the chunk legs, annotate and
  status. It pins visible-only counts, invisible equal to nonexistent
  (pages, not-found errors and texts), the check order, nothing written
  on a refused or not-found annotate, the status withholding with open
  byte-identical, error text free of message data, and KNN past 4096
  and `max_total` at the max int under restriction.
  `TestVisibility_CoversEverySR124Path` maps SR-12.4 items 1–12 to
  their coverage. It fails if a core path (items 1–10) names no table
  group, if a surface or operator path (items 11–12) names no existing
  test file, or if a table group serves no item.
- **`internal/store/visibility_items_test.go`** and
  **`internal/store/visibility_chunks_test.go`** pin the store
  restriction on each primitive: the zero value unrestricted, empty
  never widening, restriction before `LIMIT` and KNN, the constituent
  filter, the snapshot readers, and the annotate probe and external-ID
  lookup, including that the probe shares the write transaction.
- **`internal/serve/forget_visibility_test.go`** pins the operator
  forget path.
- The open-mode acceptance tests (`test/acceptance`: cross-surface
  parity, MCP annotate and status) pin that the surfaces, passing open,
  are unchanged.
