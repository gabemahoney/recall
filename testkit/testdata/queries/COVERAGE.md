# Query coverage map

Release-validation categories mapped to the test corpus
(`testkit/testdata/corpus/`), seed queries
(`testkit/testdata/queries/<category>/*.jsonl`) and acceptance tests
(`test/acceptance/`). Coverage is listed with explicit exceptions.

## Search and filter behavior

### 1. Pure semantic — PRESENT

Satisfying entries:

- `semantic/conceptual_positive.jsonl` — `semantic-conceptual-positive-cost-surprise`
- `semantic/default_mode.jsonl` — `semantic-default-mode-db-cleanup` (also locks the default-mode sentinel-removal)
- `semantic/filter_positive.jsonl`, `semantic/filter_negative.jsonl` — semantic + filter interactions

Ordering is `set` per the tier-portability rule in `testkit/queries.go`;
runner asserts top-k set membership across both surfaces via
`testkit/surfacerunner.go`.

### 2. Pure lexical — PRESENT

Satisfying entries:

- `lexical/exact_token.jsonl` — TokenBeacon positive set
- `lexical/freq_ranking.jsonl` — BM25 frequency-variance strict order
- `lexical/multiword_punctuated.jsonl` — FTS5 punctuation sanitization
- `lexical/token_absent.jsonl` — empty-result probe
- `lexical/token_with_filter.jsonl` — pre-filter proof
- `lexical/negative_filter.jsonl` — scope-narrowed empty result

### 3. Empty-query browse — PRESENT

- `browse/sec_newest_first.jsonl` — no-text, scope-filtered, `ordering=exact` newest-first top-k

### 4. Hybrid (three-hit-kinds) — PRESENT

- `hybrid/three_hit_kinds.jsonl` — three entries: hybrid positive (all three items in top-20), pure-semantic baseline (A+C only, differentiator asserted in Go), pure-lexical baseline (B+C only).

### 5. Topic recall (with summary) — PRESENT

- `chunking/topic_recall.jsonl` — pins `expected_chunks[0].topic_summary` byte-exactly against the deterministic fake-LLM output.
- `chunking/chunk_shape.jsonl` — chunk envelope constituent order + matched-constituent subset.

### 6. Recency bias on/off delta — PRESENT

- `recency/on_off_delta.jsonl` — `ordering=recency_delta`, lexical mode, TokenFreq. Runner (`testkit/queryrunner.go`) executes biased + unbiased legs and asserts every expected riser moves up in ordinal rank under decay.

### 7. Filter dimensions — mixed

Every dimension needs a positive and a negative case.

| Dimension              | Positive                                                                                                | Negative                                                                                                        | Status  |
|------------------------|----------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------|---------|
| `source`               | `browse/source_positive_negative.jsonl` — `browse-source-positive-slackfake` (SourceSlackfake + sec-triage-ring narrow, ordering=set). | `browse/source_positive_negative.jsonl` — `browse-source-negative-unknown` (SourceUnknown, ordering=empty).      | PRESENT |
| Time range (`after`/`before`) | `browse/time_range_positive_negative.jsonl` — `browse-time-range-positive-full` (TimestampRangeStart..TimestampRangeEnd + sec-triage-ring narrow, ordering=set). Also `recency/time_range_noop.jsonl` for the no-op. | `browse/time_range_positive_negative.jsonl` — `browse-time-range-negative-after-all` (TimestampAfterAll, ordering=empty). | PRESENT |
| `author`               | `browse/author_positive_negative.jsonl` — `browse-author-positive-sanjay` (AuthorSanjayNair, ordering=set across two scopes). | `browse/author_positive_negative.jsonl` — `browse-author-negative-unknown` (AuthorUnknown, ordering=empty).      | PRESENT |
| Ingest-attached metadata (`severity` on ItemInfraRedisFail; per-item `metadata_json`) | `browse/metadata_positive_negative.jsonl` — `browse-metadata-positive-severity-sev3` (matches ItemInfraRedisFail's ingest metadata). Also `annotation/key_parity.jsonl` (provenance-independence). | `browse/metadata_positive_negative.jsonl` — `browse-metadata-negative-unknown-key` (MetadataUnknownKey, ordering=empty).                                                                                                         | PRESENT |
| Post-ingest annotation | `annotation/tag_positive.jsonl`, `annotation/empty_marker.jsonl`, `annotation/browse_and_scope.jsonl`, `annotation/semantic_with_tag.jsonl` | `annotation/negative.jsonl` — AnnotationTagUnmatched empty result. | PRESENT |

Every dimension has a queries-tier
positive AND negative entry; the release-validation gate now proves
each dimension at the queries-file tier. Running:

- `test/acceptance/queries_browse_test.go` drives every browse entry
  (`browse/*.jsonl`) through the shared testkit runner.

Constants introduced for the negatives:

- `testkit.SourceUnknown` — `"no-such-source-slackfake"`.
- `testkit.AuthorUnknown` — `"no.such.author"`.
- `testkit.MetadataUnknownKey` — `"annot-fixture-metadata-no-such-key"`.

None of the above require new corpus channels — every dimension is
already exercisable against the existing corpus.

### 8. Pagination overlap/omission — PRESENT

- `pagination/browse_two_pages.jsonl` — SEC scope at k=4, union equals the 7-item scope population.
- `chunking/dedup_cross_page.jsonl` — chunk-vs-constituent dedup across page boundaries at k=1 (see also category 17 below).

### 9. Cross-surface equivalence — PRESENT

Every queries entry is dispatched through `testkit/surfacerunner.go`, which
runs the identical entry on the CLI (JSON mode) and MCP surfaces
and asserts identical IDs, order, and scores. `test/acceptance/cross_surface_equivalence_test.go`
holds the harness-level assertion. Coverage is therefore automatic on
every entry present in this document.

## Pagination and query contracts

### 10. Cursor round-trip across surfaces — PRESENT

Paginated entries (`pagination/browse_two_pages.jsonl`,
`chunking/dedup_cross_page.jsonl`) drive cursor issuance on one surface
and resume on another via `testkit/surfacerunner.go`'s cross-surface
walk. `test/acceptance/cross_surface_cursor_test.go` locks the
CLI→MCP and MCP→CLI equivalence explicitly.

### 11. Cursor rejection on malformed / version-mismatched token — PRESENT

Satisfying entries: `contract/cursor_rejection.jsonl` —

- `cursor-rejection-malformed-base64` — invalid base64 body, asserts
  `CursorErrMalformed` via `errors.As` on the returned `*core.CursorError`.
- `cursor-rejection-version-mismatched-v0` — hand-crafted `[0x00, '{',
  '}']` payload, asserts `CursorErrVersion`.

Schema: `OrderingCursorRejection`
(`"cursor_rejection"`) plus `invalid_cursor` (`*string` so `""` is
authorable) and `expected_cursor_error_kind` (one of
`CursorErrorKindEmpty` / `CursorErrorKindMalformed` /
`CursorErrorKindVersion`, registered in `testkit/constants.go`). The
runner's `runCursorRejectionEntry` dispatches through `core.QueryPage`
with the hand-crafted token and asserts `errors.As` on
`*core.CursorError` with matching `Kind`.

**Documented exception (CursorErrEmpty).** `core.QueryPage` treats an
empty `Cursor` string as a fresh query and never calls `DecodeCursor`
on it — so the empty-cursor rejection Kind is testable only at
`DecodeCursor` directly (unit tier:
`internal/core/cursor_test.go:TestCursorCodec_DecodeFailureModes`).
The `invalid_cursor` field is nonetheless a `*string` so a future
paginator that grows an empty-cursor rejection path can land the entry
without a schema change.

### 12. Default `max_total` cap of 100 — PRESENT

Satisfying entry: `contract/max_total_default_cap.jsonl` —
`max-total-default-cap-bulk-noise`.

- Filter: `source=slackfake, scope=bulk-noise-fanout` (110 items).
- `k=25`, `max_total` omitted so core applies `DefaultMaxTotal=100`.
- `OrderingMaxTotalCap`, `expected_total=100` — runner walks pages
  until `HasMore=false` and asserts total delivered == 100 with
  cursor absent on the final page.

Requires `IncludeOptionalChannels=[]string{ChannelBulkNoiseFanout}`
at Load time. The acceptance test
(`test/acceptance/queries_contract_test.go`) opts in.

### 13. Per-request `max_total` override honored — PRESENT

Satisfying entry: `contract/max_total_override.jsonl` —
`max-total-override-bulk-noise`.

- Same filter/scope as #12.
- `k=10`, `max_total=37`, `expected_total=37` — proves the override
  applies BOTH below the pre-cap candidate pool (110) AND below
  `DefaultMaxTotal=100`.

The runner threads `max_total` into every `PageRequest` in the walk;
the codec carries it into resume cursors so page-2 assertions cover
codec round-trip as well.

### 14. Half-life validation rejection (zero, negative, non-finite) — PRESENT with documented exception

Satisfying entries: `contract/half_life_validation.jsonl` —

- `half-life-zero-mcp-reject` — `raw_half_life_days=0`, asserts the MCP
  `recall_query` handler's `half_life_days must be` rejection text.
- `half-life-negative-mcp-reject` — `raw_half_life_days=-1.5`, same.

The runner's `runErrorCaseEntry` dispatches each entry through the
in-process MCP `recall_query` binding (`mcp.NewInProcess` over the
SDK's in-memory transport pair, feeding the real `handleQuery`
validation — an exported testing seam),
threading `raw_half_life_days` verbatim from disk. The handler's
`"half_life_days must be"` phrasing (`internal/mcp/server.go:464-468`)
is asserted as a substring of the error-shaped tool result
(`IsError=true`) — substring match, so the exact surface-owned wording
can change without re-authoring the fixture.

**Documented exception (NaN / ±Inf).** JSONL cannot express these
tokens (RFC 8259 §6). Coverage stays at:

- CLI parse layer — `cmd/recall/query_recency_flags_test.go`.
- Loader layer — `testkit/queries.go:validateAndResolve` +
  `testkit/queries_test.go` (rejects at load time).
- MCP handler — the `IsNaN` / `IsInf` branch in
  `internal/mcp/server.go:386`.

The RawHalfLifeDays field is a `*float64` so the loader deliberately
does not sanitise it — a future JSON encoding that supported NaN
sentinels could author a NaN entry without a schema change.

Also note: `core.QueryPage` does NOT reject invalid half-life at the
core seam (silently no-ops on `<=0`); the runtime rejection is a
surface-layer contract. The runner dispatches through MCP for that
reason.

### 15. Recency no-op under explicit time range — PRESENT

- `recency/time_range_noop.jsonl` — semantic + full-corpus after/before, `ordering=recency_noop`, `half_life_days=1`. Runner asserts biased/unbiased envelope-ID identity.

### 16. Recency no-op under browse — PRESENT

- `recency/browse_noop.jsonl` — browse mode, `half_life_days=1`, scope-filtered. Runner asserts biased/unbiased envelope-ID identity.

### 17. Chunk-vs-constituent dedup across page boundaries — PRESENT

- `chunking/dedup_cross_page.jsonl` — TokenChunkPeak, k=1 paginated. Page-1 chunk envelope + page-2 SingleAlpha singleton; within-page and across-page dedup pinned via `expected_chunks` constituent-co-occurrence sweep.

### 18. Failure matrix — PRESENT with documented exception

The availability matrix has four rows (embedder down, chunker down, upgrade in progress,
SQLite unavailable). Coverage today:

| Row                             | Queries-tier entry                                        | Acceptance-tier                                                                                                |
|---------------------------------|-----------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------|
| Embedding backend down          | `failure_matrix/embedder_down.jsonl` (`failure-matrix-embedder-down`)       | `test/acceptance/status_embedder_down_test.go` + `queries_semantic_test.go` refusal assertions.               |
| Chunking backend down           | `failure_matrix/chunker_down.jsonl` (`failure-matrix-chunker-down`)         | `test/acceptance/status_chunker_down_test.go`; query path unaffected (asserted in same file).                 |
| Upgrade in progress             | `failure_matrix/upgrade_in_progress.jsonl` (`failure-matrix-upgrade-in-progress`) | `test/acceptance/status_upgrade_in_progress_test.go` + the upgrade_*_test.go family.                          |
| SQLite unavailable              | — (documented exception below)                                              | `test/acceptance/status_sqlite_down_and_hang_test.go` — DOCUMENTED EXCEPTION, unit-tier only. |

Each queries-tier entry names its fault via a `testkit.FaultMode`
constant (`FaultModeEmbedderDown`, `FaultModeChunkerDown`,
`FaultModeUpgradeInProgress`) and pins the per-surface status triple
(query state + ingest state + reason contract) plus the expected
query behavior during the fault (refusal-with-reason for the two
query-down rows; a lexical query that must SUCCEED for the
ingest-only chunker row). Schema extension
lives in `testkit/queries_failure_matrix.go` (`Fault`,
`ExpectedStatus`, `ExpectedQueryError` fields on `rawEntry` /
`QueryEntry`); loader validation asserts every not-operational
reason contains the pinned `availability.Reason*` constant so a
wording drift in `internal/availability/types.go` fails at load
rather than at the release-validation gate. Unit-tier proof of the
schema + shipped entries lives in
`testkit/queries_failure_matrix_test.go`.

The release-validation runner drives these entries end to end: inject the
fault, assert the status triple across CLI and MCP, execute the query
(refusal with reason or success), then remove the fault. The failure-matrix
handler is a branch of the existing one-command release suite.

**SQLite exception.** SQLite unavailability is covered only at unit tier.
Faulting the database underneath a live binary is impractical, so
`test/acceptance/status_sqlite_down_and_hang_test.go` uses
`testkit/faultsidecars.go` and `testkit/dbfault.go` to prove the contract
at the seam. The coverage status explicitly includes this exception.

## Corpus literal enforcement

`testkit/lint_test.go:TestNoCorpusLiteralsOutsideTestkit` sweeps
every `*_test.go` outside `testkit/` for corpus literals (external IDs,
channel names, author handles, distinctive first-40-rune text fragments,
and every `AllAnnotationTagLiterals` entry). The lint enforces itself
mechanically; a violation fails the build and names the offending file
and line.

The deny-set is derived from `AllItemExternalIDs`, `AllChannels`,
`AllAuthors`, `AllAnnotationTagLiterals` and loaded corpus text. Add new
external IDs, tags and keys to `testkit/constants.go`, and tag-shaped
literals to `AllAnnotationTagLiterals`, so the lint catches literals in
tests. Corpus edits update the deny-set automatically.

## Optional corpus and recency coverage

`testkit/testdata/corpus_optional/bulk-noise-fanout.jsonl` contains 110
items in `ChannelBulkNoiseFanout`, authored by `AuthorOrionMatsuda`, each
carrying `TokenBulkNoiseSentinel55`. Their timestamps are strictly after
`TimestampAfterAll`. `Options.IncludeOptionalChannels` opts in; its nil
default preserves the base corpus and its at-most-`MaxK` candidate pool.
Bidirectional drift checks use `AllOptionalChannels` and
`AllOptionalItemExternalIDs` when enabled.

The release-validation loader must pass `AllOptionalChannels` to
`testkit.Options.IncludeOptionalChannels`, as
`test/acceptance/queries_contract_test.go` does. Otherwise the default-cap
and per-request-override checks lack enough candidates: `max_total_cap`
fails because the delivered total does not reach `expected_total=100`.

No 90-day timestamp-spread channel is needed for the recency swap.
`recency/on_off_delta.jsonl` uses `ItemAlphaFreqTriple` (2027-01-13, TF=3)
and `ItemAlphaFreqSingle` (2027-01-14, TF=1) with `half_life_days=1`.
The one-day gap suffices. Revisit a wider spread only if a real-embedder
ranking check needs it.

## Summary matrix

| # | Category                                     | Status                         |
|---|----------------------------------------------|--------------------------------|
| 1 | Pure semantic                                | PRESENT                        |
| 2 | Pure lexical                                 | PRESENT                        |
| 3 | Empty-query browse                           | PRESENT                        |
| 4 | Hybrid three-hit-kinds                       | PRESENT                        |
| 5 | Topic recall with summary                    | PRESENT                        |
| 6 | Recency on/off delta                         | PRESENT                        |
| 7 | Filter dimensions (source/time/author/metadata/annotation) | PRESENT                        |
| 8 | Pagination overlap/omission                  | PRESENT                        |
| 9 | Cross-surface equivalence                    | PRESENT                        |
| 10 | Cursor round-trip across surfaces           | PRESENT (plus queries-tier `pagination/cursor_roundtrip.jsonl` naming MCP issuing/resuming surfaces on-disk) |
| 11 | Cursor rejection malformed/version-mismatched | PRESENT with documented exception (empty-cursor Kind unreachable at core.QueryPage; unit tier only) |
| 12 | Default max_total cap of 100                 | PRESENT (contract/max_total_default_cap.jsonl over opt-in bulk fixture) |
| 13 | Per-request max_total override               | PRESENT (contract/max_total_override.jsonl) |
| 14 | Half-life validation rejection               | PRESENT with documented exception (NaN/±Inf uncodable in JSONL; unit-tier PRESENT) |
| 15 | Recency no-op under explicit time range      | PRESENT                        |
| 16 | Recency no-op under browse                   | PRESENT                        |
| 17 | Chunk-vs-constituent dedup across pages      | PRESENT                        |
| 18 | Failure matrix                          | PRESENT with documented exception (three non-SQLite rows shipped in `failure_matrix/`; SQLite-down unit-tier only) |
