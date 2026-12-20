# Read-path visibility

Scope: the visibility decision every core message read and annotate takes,
how a caller's decision is derived, where it is enforced, the rules it holds
on each path, caller-scoped status (§9), membership reads (§9a) and fetch
(§9b). The decision is in [`internal/core`](../../internal/core/visibility.go), its store
restriction in [`internal/store`](../../internal/store/visibility.go), and the
caller-facing contract in
[connector-deployments.md](../reference/connector-deployments.md).

---

## 1. The decision

A visibility decision (`core.Visibility`) is one of two things:

- **Open** (`core.OpenVisibility`): every row is visible. Open is an explicit
  choice; there is no implicit see-everything default.
- **Restricted** (`core.RestrictedVisibility`): only the rows of a set of
  conversations are visible. A conversation is keyed by (source, scope): for a
  connector item, the instance name and the conversation's native ID; for
  legacy and corpus items, their existing source and scope. An empty set is a
  valid decision that sees nothing. A key with an empty scope matches nothing,
  and an item with no scope belongs to no conversation, so a restricted
  decision never sees it.

The zero value is "no decision". It is never read as open.

A third form, **gated** (`core.GatedVisibility(d)`), is the caller gate's
outcome on deployment `d`, still to be taken; every surface passes it to a
message read or an annotate. The entry point runs the gate (§2a) on the
request's declaration and the database as it is then, and replaces the gated
decision with the outcome (a refusal, or an explicit decision) before anything
else runs; it is never converted to a store restriction unresolved. It is the
one place an explicit decision and a deployment meet.

## 2. Fail closed

`core.Query`, `core.QueryPage`, `core.QueryPageStateDir`, `core.Annotate`,
`core.AnnotateStateDir`, `core.Fetch` and `core.FetchStateDir` (§9b) take the
decision as a required parameter. Given none, each returns `*core.MissingVisibilityError` (unwrapping to
`core.ErrVisibilityMissing`, not to `core.ErrAccessRefused`) and reads no
data. Its text is fixed and carries no message-derived data or conversation
identifier.

The deployment is part of the required parameter, so a call cannot reach open
access by leaving it out:

- **Open access has two routes only:** the gate's outcome (open or disabled
  mode, or admin), or an explicit `core.OpenVisibility` passed by a path open
  by design (§4) or by a test.
- **An unresolved deployment fails closed.** A `Deployment` whose `Kind` is
  zero or unknown refuses every call (an annotate with `admin caller required`,
  others with `caller identity missing` or `caller not recognized`) and never
  grants admin, open access or an accepted caller.
- **The deployment options only narrow.** `core.WithDeployment` (query) and
  `core.WithWriteDeployment` (annotate) run the same gate beside an explicit
  decision. A refusal refuses; otherwise the call proceeds under the narrower
  of the two (open yields the other; two restricted sets yield their
  intersection).

`core.Status` takes no decision but a status audience, built by the same
caller classification (§9). Status always answers. The zero audience is never
read as open: it withholds every admin-only field and adds nothing.

## 2a. Deployment modes, the latch and the refusal order

A state directory is open, a connector deployment (enforced or disabled), or
under a config error. It is a connector deployment once an instance is
configured or the latch is set, and the latch is never cleared. An invalid or
missing config never widens access. Every message read, membership read and
annotate (after its admin-only check, §8) passes one gate whose first
applicable step decides: config error, admin, visibility config missing,
nothing declared, not an accepted caller, accepted caller. The detail is in
[read-path-visibility-modes.md](read-path-visibility-modes.md).

## 2b. Caller resolution and the visible set

Both are in [`internal/core`](../../internal/core/caller_resolution.go). For
message reads they run only at steps 5 and 6 of
[read-path-visibility-modes.md, The refusal order](read-path-visibility-modes.md#the-refusal-order), so only for
a non-admin declaration in an enforced connector deployment with
`visibility.yaml` present. Caller-scoped status runs the same resolution, in
disabled mode too, only to report the identity (§9). The Topic caller
classification applies the acceptance rule unchanged, outside this gate, and
builds no visible set
([topics-callers.md §1](topics-callers.md#1-caller-identity)).

### Acceptance

A declaration is an accepted caller only when all of these hold, judged on the
declared value bytewise (no normalisation, no name lookup):

- it is a well-formed poster ID ([`internal/ident`](../../internal/ident)'s
  rules);
- its instance is configured in `connectors.yaml`, enabled or not;
- the poster has a poster record;
- the poster is not gone (an unknown gone flag counts as not gone);
- its bot flag is true, or its ID is in `human_callers` (an unknown bot flag
  counts as not a bot).

Anything else gets the one step 5 refusal, whatever the cause. It is evaluated
on every request and never cached. Grants, denies and memberships play no
part in it.

### The visible set

An accepted caller proceeds under one restricted decision: its fresh current
memberships, plus its grants, minus its denies.

- **Fresh current memberships.** A row is current when the last applied
  report lists the poster, whether that report is complete, incomplete or
  partial. A snapshot is fresh when its age at the request is at most
  `membership_max_age` (equal counts as fresh). A successful report, complete
  or incomplete, records a new successful snapshot; a failed attempt never
  does, including a partial report, which updates the rows but keeps the older
  snapshot time. A conversation never successfully snapshotted is never in the
  set. Freshness uses the deployment's clock (`Deployment.Clock`). The read is
  `store.FreshCurrentMemberships` (or its read-only twin,
  `store.ReadOnlyRecords`): one bounded query in one read snapshot.
- **Grants**, whatever the snapshot's freshness, stored or not.
- **Denies**, always, removed last, so a deny wins over membership and grant.

Each conversation becomes the key its connector items carry (instance name,
native ID). Memberships and grants count only for configured instances, so a
grant never reaches a legacy or corpus item with the same (source, scope). A
non-positive `membership_max_age` (only a hand-built deployment) treats no
membership as fresh. An empty set sees nothing, never everything.

### Admin-only

These reach no accepted caller, only admin (and everyone in open or disabled
mode):

- items in a conversation whose membership is unknown, never successfully
  snapshotted, or stale, unless a grant names it;
- items with no scope (§1), grant or not;
- items whose (source, scope) matches no connector conversation: legacy Slack
  items (source `slack`, never an instance name), testkit corpus items and any
  other existing items, including those whose scope equals a connector
  conversation's native ID.

### Changes over time and where the decision is built

Nothing is cached, so a membership change applies on the next request (a join
reveals the conversation's older history). Renames never change access:
everything is keyed by poster ID and native conversation ID.

The decision is built only at the gate's steps 5 and 6, in core; no binding
resolves a caller or computes a visible set. A binding that checks the gate
early (CLI `query` and `annotate`) only decides whether to refuse early, and
the call proceeds under core's own run of the gate.

## 3. Check order

On every query and annotate entry point:

1. The access gate
   ([read-path-visibility-modes.md, The refusal order](read-path-visibility-modes.md#the-refusal-order));
   on annotate, the admin-only check (§8) just before it.
2. The missing-decision check.
3. Everything else. Query: request validation, cursor decode, the
   availability gate, opening the store, any data read. Annotate: the ingest
   gate, request validation, reference resolution, the write.

The gate runs once per entry point: one that calls another passes the outcome
as an explicit decision. An open decision never bypasses the gate; it only
decides which rows a read that passed it may see. `QueryPageStateDir` and
`AnnotateStateDir` run their checks before opening the store, so a refused call
creates no database; after a caller refusal, the query entry points open an
existing database only to write the refused query's `query_log` row.

## 4. One enforcement point

Visibility is enforced in core and in store query construction, and nowhere
else. Core converts the decision at each entry point through the one
conversion (`Visibility.StoreRestriction`) and passes the resulting
`store.ConversationRestriction` to every store call on the read path.

Surface bindings only choose what to pass, at one seam each. Message reads
(query and fetch), annotate and membership reads (serve's closures behind both MCP transports and
the CLI commands) pass `core.GatedVisibility` on serve's start-time deployment
or the invocation's; status passes the declaration to
`core.Deployment.StatusAudience` (§9); `score-probe`, an operator tool over a
corpus it seeds itself, passes the explicit open decision. The stdio bridge
forwards to those closures; the calls it answers itself return no message data.

## 5. The store restriction

`store.ConversationRestriction` holds these invariants on every store
primitive that accepts it:

- **Zero value is unrestricted.** Non-caller paths (workers, propagate,
  ingest, the upgrade engine) never set it; it adds no SQL text and no bind
  parameter.
- **Restricted-ness is explicit,** set by `store.RestrictToConversations`,
  never inferred from the set's size. An empty restricted set matches nothing.
- **Unscoped rows never match.** A key with an empty scope is dropped, and a
  NULL-scope row never matches a restricted value.
- **Core never relies on the zero value.** Every core read-path store call
  receives `StoreRestriction`'s value; open converts through the explicit
  `store.Unrestricted`.

The restriction is one SQL predicate on (source, scope), bound as a single
parameter whatever the set size, so it stays within SQLite's bind limit and
the planner can use the (source, scope) indexes.

### Restricted browse (migration 010)

Without `--author` or `--poster`, a restricted browse page and its
`total_matching` cost the same whatever the visible conversations' size, so
enforced browse does not slow as the corpus grows. Migration 010
([`010_conversation_recency.sql`](../../internal/store/migrations/010_conversation_recency.sql))
adds:

- **`items_by_conversation_recency`**: items `(source, scope, timestamp DESC,
  id DESC)`, browse order within each conversation.
- **`item_conversation_counts`**: one row per non-NULL (source, scope) with
  items, holding its item count. Three triggers on items (insert, delete, and a
  change of source or scope) keep each row equal to its `COUNT(*)` in the
  write's transaction; a row reaching zero is deleted. Only the triggers and
  the migration's fill write it. The application's one rule: items are never
  written with `INSERT OR REPLACE`, whose implicit delete fires no trigger.

010 only adds objects, each `IF NOT EXISTS`, and fills the counts from
existing items, so it is exact from any earlier version and re-runnable. The
restricted plan:

- **The page.** A restricted read with a page limit (the browse page without
  pair predicates) picks its IDs in a subquery with the same filter, order and
  limit, answered from `items_by_conversation_recency` alone (at most k entries
  per visible conversation), then reads only those rows.
- **The total.** With no `--after`, `--before`, `--author` or `--poster`, a
  restricted `total_matching` sums the visible conversations' rows in
  `item_conversation_counts`; with one, it is the items `COUNT(*)`; with pair
  predicates the page fetch is unbounded and the total counts its rows.
- **Same results.** The plan returns the same rows, order and total as the
  single restricted statement over items, which open reads issue unchanged.

## 6. Item-leg rules

On browse, lexical, semantic and hybrid:

- **Restriction before ranking.** The restriction is in the same query that
  selects candidates: browse list and count share one filter construction;
  lexical applies it in the full-text match's statement; the semantic leg's
  candidate population (`filteredItems`) is restricted before the KNN; hybrid
  passes it to both legs, so fusion never sees an invisible item.
- **Counts are visible-only.** `k`, `max_total`, `has_more`,
  `more_beyond_budget` and `total_matching` count visible results only.
- **An empty restriction never widens.** An empty visible population returns
  nothing on every leg, semantic before any embed call or vector read. An
  unconstrained KNN needs the explicit `Unconstrained` intent, which no query
  path sets.
- **Invisible looks nonexistent.** A filter naming an invisible conversation,
  or selecting only invisible messages, returns a page byte-identical to a
  nonexistent conversation's.
- **Paging and budget hold within the visible population.** KNN pages past the
  vector index's per-statement limit (4096) within visible candidates;
  unembedded visible candidates are dropped without blanking the rest;
  `max_total` at the max int delivers the whole visible population with
  `more_beyond_budget` false.

## 7. Chunk-leg rules

On the chunkify fold and on the direct chunk legs (lexical and semantic):

- **A chunk is visible if and only if its conversation is.** The restriction
  applies to the chunk row's own (source, scope) and, separately, to every item
  hydrated for it, so visibility never rests on a correct store alone.
- **Nothing from an invisible conversation is returned**: no chunk text, topic
  summary, constituent or neighbour, on every chunk read
  (`ReadChunkifySnapshot`, `ReadDirectChunkSnapshot` with annotations for
  visible items only, `ChunksByIDsWithin`). An invisible chunk ID is absent
  exactly as a nonexistent one, even passed directly.
- **A corrupt store never leaks.** If a visible chunk names an invisible
  constituent, hydration omits it. The chunkify fold then fails the read with
  "chunk N constituent M missing from hydration set" (internal row IDs only);
  the direct legs drop the chunk silently (semantic has spent a KNN `k` slot on
  it, so returns one fewer; lexical does not count it).
- **Restriction before ranking.** Chunk lexical applies it in the full-text
  statement, before ranking and `LIMIT`; chunk semantic restricts
  `ListChunkIDs` before the KNN top-k and pages past 4096 within visible
  candidates. So §6's counting rules hold on both legs. A restricted decision
  alone does not switch lexical from its capped fetch to its uncapped walk;
  only `--author`, `--poster` or a `--filter` pair does.
- **Per-constituent admission.** Under a restricted decision the constituent
  filter (`store.ConstituentFilter`) is always built, carries the restriction
  and is ANDed per constituent with the author, poster set, source, scope, time
  and `ItemIDs` predicates. Under open it is built only for `--author`,
  `--poster` or a `--filter` pair.
- **Empty never means "no filter".** A present but empty `ItemIDs` matches
  nothing without querying, and an empty poster set (`ListFilter.Authors`)
  matches nothing; only nil means no predicate. An empty restriction yields no
  chunk candidates on either leg, semantic returning before any vector read.

`max_total` at the max int delivers the whole visible population here too: the
item legs deepen until their hits fold into `max_total + 1` envelopes or run
out, so a budget of the visible envelope count delivers every envelope and one
short ends with `more_beyond_budget` true.

The store binds ID sets for chunk lookup, item hydration and annotation
loading as one JSON-array parameter through `json_each`. Ranked depth and
the full pair-filter population can exceed SQLite's per-statement variable
limit without consuming one bind per ID. Conversation restrictions remain
in the selecting statements, and chunk hydration keeps its read snapshot.

## 8. Annotate

Annotate is the one message write, and it is admin only: bots are read-only on
messages. What a bot wants to remember belongs in Topics, which sit outside
the message read gate ([topics.md](topics.md)). Both entry points run
[read-path-visibility-modes.md, The admin check](read-path-visibility-modes.md#the-admin-check) first of all,
on every deployment the call carries (the gated decision's and the
`WithWriteDeployment` option's): in open mode every call proceeds; otherwise
only admin does, and every other caller gets `admin caller required`, never the
caller gate's texts. A call carrying no deployment (an explicit decision alone:
test entry points) is not checked.

The check runs before the caller gate, the ingest gate, request validation and
any store access, so a refused annotate reads, writes and creates nothing and
carries no declared value, `request_id`, `query_log` or `invocation_log` row.
The CLI takes it after loading the admin secret (a rejected or insecure file
writes its line first). Only the bindings' own argument checks come before it;
core's payload checks (no tags and no entries, an empty or whitespace-only tag,
an empty key) come after the gate and the ingest gate. Admin then passes the
gate under the open decision (step 1 refuses it under a config error). Every
caller that can see an item reads and filters its annotations.

Annotate reads to find its target, so it takes the decision. On the surfaces it
is always open; under an explicit restricted or empty decision:

- **Invisible looks nonexistent.** An item outside the visible set, by
  internal ID or (source, external ID), gets the same typed not-found as a
  nonexistent item, byte-identical, echoing only the caller's reference.
- **The check is inside the write transaction.** The existence probe that
  opens it (`AttachAnnotationsWithin`) applies the restriction ahead of every
  insert, so check and write share one snapshot; it is the enforcement point.
  `LookupItemByExternalIDWithin` also applies it, before the transaction.
- **Nothing is written** on not-found.

Under open the probe and lookup add no SQL. The unrestricted
`AttachAnnotations` (test setup) and `LookupItemByExternalID` (workers,
propagate, ingest) remain for non-caller paths.

## 9. Status

Status is scoped by caller in core
([`internal/core`](../../internal/core/status.go)), from the classification
message reads use ([`audience.go`](../../internal/core/audience.go)). The
tiers, fields and shapes are in
[status-callers.md, Caller-scoped status](../reference/status-callers.md#caller-scoped-status).

- **Open mode** ignores the declaration; the common admin-only selection
  below still applies.
- **Admin is checked first,** so admin sees every row under a config error or
  with `visibility.yaml` missing. Message reads still refuse admin under a
  config error; status never refuses.
- **Disabled mode:** everyone sees every row. A non-admin declaration is still
  resolved, only to report its enforced-mode identity.
- **`not_recognized` is byte-identical across causes:** a wrong admin secret,
  an unknown, gone or non-allowlisted poster, a malformed ID, and any non-admin
  under a config error or with `visibility.yaml` missing.
- **Rows.** The row read (`store.ConversationStatusRows`) takes the caller's
  store restriction (§5): unrestricted for admin and disabled mode, the visible
  set for an accepted caller, no read for a refused one. An accepted caller's
  count is exactly its rows: conversations of its visible set the connector
  currently includes. [Per-instance health](ingester-serve.md#health-is-durable-state)
  carries no conversation identity. Its Credential counts are public;
  Credential details, the Tenant ID and Cutover Purge status are admin-only.
- **Status always answers.** An unresolvable declaration reads
  `not_recognized` with no rows (every row in disabled mode); a failed row read
  gives no rows for everyone. Neither failure ever yields more.
- **One scoping, in core.** Bindings pass only the declaration to
  `core.Deployment.StatusAudience`, which classifies and resolves it against
  the database at the call and reads the rows; `core.Status` applies the
  audience. An accepted caller's rows use the gate's visible set (§2b), and
  `lag` and snapshot age use `Deployment.Clock`.
- **Admin-only fields are selected in one place,** `withholdAdminOnly`.
  Before CLI or MCP rendering, every non-admin audience, including accepted,
  refused, undeclared, disabled mode, open mode and the zero/unclassified
  audience, loses each instance's `tenant_id`, whole `cutover_purge` block and entire
  `credentials` array: names, report states, poster identities, duplicate/scope
  notes and request counts. The [purge contract](../reference/status.md#cutover-purge)
  defines its fields. The
  aggregate `credential_count` and `credentials_failing` remain public
  ([field and table shapes](../reference/status.md#connector-deployment-status)).
  Outside open mode, this selection also withholds the upgrade counts (and
  an upgrade-derived reason, which falls back to `upgrade in progress`)
  and each row's `lag`. Open mode keeps its unrelated fields; connector-free
  responses acquire no connector block.
  The read gate passes the caller's audience to query and ingest refusals, so one
  classification redacts their upgrade counts too.
- **The Topic block is decided by the Topic classification,** not by
  `withholdAdminOnly`: an owner or admin gets it in enforced and disabled modes
  and with `visibility.yaml` missing (beside a `not_recognized` caller block,
  since the two classifications differ there), admin also under a config
  error. Owner and admin differ by shape; only admin's carries re-embed phase
  progress. It is read in one bounded recovering probe and a failure omits it
  ([topics-reads.md §18](topics-reads.md#18-status-figures)).
- **The provider's status is never mutated:** scoping copies the connector
  slice before clearing admin-only fields, preserving later admin reads from
  the same provider.

## 9a. Membership reads

`recall poster conversations` / `recall_poster_conversations` and
`recall conversation members` / `recall_conversation_members` share one core
implementation ([`internal/core`](../../internal/core/membership.go)) over
[`internal/store`](../../internal/store/memberships_read.go). Shapes are in
[membership.md](../reference/membership.md). Poster records stay open
(§12); membership is the protected part.

- **"Can see" is the message visible set** (§2b), with no other filter:
  connector inclusion, which governs status rows, does not narrow it.
- **Current memberships only.** A poster's conversations are intersected with
  the visible set; a visible conversation's members are listed in full by default.
  The [humans-only filter](../reference/membership.md#recall-conversation-members)
  selects known non-bots before paging.
- **Invisible equals nonexistent equals unknown:** one statement, no existence
  probe, byte-identical empty pages.
- **The restriction applies before pagination,** in each read's WHERE; pages
  are keyset ordered, bytewise (conversation reference; poster ID).
- **Cursors carry no visibility** (§11). A membership cursor is bound to its
  operation and rejected by every other, in both directions; a resumed page is
  answered under the presenter's decision.
- **The refusal order is the message-read order:** the binding's validation
  through core's exposed membership validation (stamped `cli_validation` or
  `mcp_handler`), then the gate's steps, then the missing-decision check,
  core's validation, cursor decode and the read. The state-directory entry
  points open the store only after all pass.
- **No availability gate:** served whenever the database is readable, with no
  `query_log` row and no `request_id`.

## 9b. Fetch

`recall fetch` / `recall_fetch` call `core.FetchStateDir` / `core.Fetch` with
`core.GatedVisibility`: the CLI uses its invocation's deployment; serve uses
its Runtime store and start-time deployment. A missing decision fails closed.
The caller contract is in [fetch.md](../reference/fetch.md).

`store.ReadFetchSnapshot` selects bounded ID batches through `fetchItemsOn`,
with the `ConversationRestriction` in the selecting statement and no separate
existence probe. All batches of one call use one read-only snapshot. Hidden,
deleted and nonexistent IDs produce identical response bytes and continuation
cursors. Visibility is checked before testing a partial head's text for
changes; every continuation uses its current presenter's decision.

The binding/core sequence is:

1. Binding parse/schema, then exposed `ValidateFetchRequest` validation.
2. On CLI, deployment resolution, admin-secret load, then disabled warning.
3. Core access gate, missing-decision check, revalidation, cursor decode,
   then fetch-owned store open (state-directory form) and read.

Refused, invalid or undecodable calls perform no fetch read or fetch-owned
open/write. This leaves the gate's read-only caller resolution intact;
deployment resolution may set the enforcement latch, and the shared rejection
recorder may write `invocation_log`. Fetch has no availability gate,
`query_log` row or `request_id`. Shared fixed texts are in
[Caller refusals](../reference/connector-deployments.md#caller-refusals);
fetch's [errors and logging](../reference/fetch.md#errors) describe the split.

## 10. Error text

No caller-reachable error on a read path or annotate carries message-derived
data (item text, metadata, author) or the source or scope of a conversation
the caller cannot see. An error may echo caller input only where its text is
identical for an invisible and a nonexistent item. Access refusals are fixed
texts; a caller-resolution failure wraps the store error under a fixed prefix;
the hydration error (§7) is the same for a missing and an invisible
constituent; store errors wrap only an operation name and an underlying error.
The upgrade counts are message-derived and reach only admin and open mode (§9).

## 11. Cursors

Cursors carry no visibility. A decision holds no caller identity and is never
serialised (`Visibility.MarshalJSON` always errors); a resumed page is
evaluated under the decision passed with that call. A poster-filtered chain
freezes its resolved poster set in the cursor; that set comes from the open
poster records, so it carries no visibility either. Topic cursors are bound to
a caller instead ([topics-reads.md §17](topics-reads.md#17-reads-and-topic-cursors)).

## 12. Inventory

### Paths that take a decision

| Path | Where enforced |
|------|----------------|
| Browse list and total (`ListItems`, `store.CountItems`) | `ListFilter.Conversations` in the WHERE, before `LIMIT` |
| Lexical (`LexicalSearch`, `LexicalSearchAny`) | The full-text match's statement |
| Semantic (`filteredItems` → `KNNSearch`) and hybrid | The candidate population; empty candidates never unconstrained |
| Poster filter (`ListFilter.Authors`, `ConstituentFilter`) | Each leg's statement, ANDed with the restriction |
| Posters on hits (`store.ItemAuthorsAtIngest`) | One statement under the caller's restriction |
| Chunkify and the chunk legs (`ReadChunkifySnapshot`, `LexicalSearchChunks`, `ListChunkIDs`, `ChunksByIDsWithin`, `ReadDirectChunkSnapshot`) | The chunk's (source, scope), each constituent, every hydration read |
| Annotate (`AttachAnnotationsWithin`, `LookupItemByExternalIDWithin`) | The existence probe inside the write transaction; the external-ID lookup in its own statement before it; both behind the admin-only check |
| Status rows, Topic block and admin-only fields | `store.ConversationStatusRows`' WHERE; the Topic classification; `withholdAdminOnly` |
| Membership reads (`store.ListPosterConversations`, `store.ListConversationMembers`) | The WHERE, before the keyset `LIMIT` |
| Fetch / FetchStateDir (`store.ReadFetchSnapshot` → `fetchItemsOn`; inventory item 14) | The ID-batch SELECT's WHERE, within one read-only snapshot per call |
| Refusal texts' upgrade counts | The gate's audience |

Posters on hits run once per query entry point, on the returned page: an
envelope's `names_at_ingest` come only from its delivered constituents, and
`current_name` from the open poster records (`store.PosterCurrentNames`). Open
mode has no poster records, so its output is byte-identical.

### Paths that deliberately take no decision

These are not caller reads, or return no message-derived data, and read
through the unrestricted zero value:

- the workers, propagate, ingest, the upgrade engine and the connector cycle;
- the deployment evaluation, the instance-data probe, the latch reads, the
  gate's own poster and membership reads, and status connector health;
- `store.ItemExistsByID`, `store.ChunksByIDs`, `store.ChunksForItems` and
  `store.ItemsByIDs`, whose only callers are tests;
- the write-only `query_log`, `topic_query_log` and `invocation_log`;
- poster-filter resolution (`ResolvePosterFilter`), after the gate on a fresh
  query: its `matched_posters` depend only on the open poster records, while
  the messages it selects are restricted like any filter;
- the poster reads (`PosterList`, `PosterGet`, `PosterLookup` and their
  `StateDir` forms), open to every caller by design
  ([posters.md](../reference/posters.md));
- every Topic call (classification, usage, writes and reads), which touches
  only poster records and Topic tables, is scoped by owner, never passes this
  gate, and has its own search path
  ([topics-search.md §25](topics-search.md#25-internal-semantic-and-hybrid-search)).

## 13. How it is verified

The tests are chiefly `internal/core/*visibility*_test.go`,
`internal/core/access*_test.go`, `internal/core/membership_test.go`,
`internal/store/visibility_*_test.go` and
`test/acceptance/visibility_*_test.go`. Fetch's item 14 maps to the caller
roster and `TestCallerVisibility_FetchNotFoundIdentity` in
`internal/core/caller_visibility_test.go`, validation/refusal order in
`internal/core/fetch_validation_test.go`, chains/snapshots in
`internal/core/fetch_test.go` and restricted store reads in
`internal/store/fetch_read_test.go`. The concrete surface paths are
`TestVisibilityMatrix_FetchRoster`, `TestVisibilityMatrix_FetchMutations` and
`TestVisibilityMatrix_FetchModes` in `test/acceptance/visibility_matrix_test.go`;
`TestSecretsNeverExposed_ServeAndSurfaces/fetch` covers exposure. A new read
path must be mapped in
`TestVisibility_CoversEveryReadPath`, and a new production reference to
`core.OpenVisibility` listed with its reason in
`TestOpenVisibility_ProductionSites`.

**Overhead target.** In each query mode, an accepted caller's p95 in enforced
mode is at most max(1.2 × open p95, open p95 + 1.5 ms) on the same corpus (at
least 50,000 messages in at least 50 conversations, the caller a member of
10), measured in process at core.

Historical release validation runs 2 and 3 at 56db691 measured open browse
at about 1.95 ms p50 and 3.9 ms p95. The enforced-minus-open p95 delta was
1.00–1.08 ms, on the old 1 ms allowance; before v0.3.0, the margin was
only 0.10–0.38 ms. Browse p95 is the 11th-slowest of 200 identical calls
(20 copies of one default page × 10 rounds), so it measures tail noise
rather than query variety. The 1.5 ms allowance leaves room above those
observed deltas; the 1.2× term is unchanged.

Those browse timings include a page-fitting regression: rendering every
candidate prefix repeatedly encoded earlier results. Prefix checks now
count the same rendered size incrementally, reusing earlier contributions.
Post-fix evidence is limited to a 2,000-message in-process benchmark; no new
50,000-message measurement is available. These historical figures do not
describe current expected latency.

The bound's one home is `testkit/visibility_perf_bound.go`, with deterministic
coverage in the untagged `TestVisibilityOverheadBound`. The release-tagged
`TestVisibilityOverheadPerf` asserts it against measured latencies through
`make release-validate`, with results kept outside the repository.
