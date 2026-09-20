# SR-10.4 Coverage Audit (Epic E16 / t3.o7w.yr.sc.xv)

Authoritative map of every SR-10.4 release-validation category against the
existing test corpus (`testkit/testdata/corpus/`), the seed query set
(`testkit/testdata/queries/<category>/*.jsonl`), and the acceptance suite
(`test/acceptance/`). Each row is **PRESENT**, **PARTIAL**, or **MISSING**,
with pointers to satisfying files and — where not PRESENT — concrete fill
requirements the downstream fill subtasks (`t3.o7w.yr.sc.bw`, `.wu`, `.fb`,
`.g1`) must satisfy before the E16 gate can close.

Category order follows SR-10.4 (PRD release-validation categories first,
then SRD-added behaviors, then the SR-8 failure matrix).

Read `SR-10.4` in `Ideas/b.iib/t1.iib.mv/t1.iib.mv.md` and the PRD's
Release Validation section (`Ideas/b.iib/t1.iib.gf/t1.iib.gf.md` line 185+)
alongside this file.

## PRD categories

### 1. Pure semantic — PRESENT

Satisfying entries:

- `semantic/conceptual_positive.jsonl` — `semantic-conceptual-positive-cost-surprise`
- `semantic/default_mode.jsonl` — `semantic-default-mode-db-cleanup` (also locks the SR-5.1 default-mode sentinel-removal)
- `semantic/filter_positive.jsonl`, `semantic/filter_negative.jsonl` — semantic + filter interactions

Ordering is `set` per the tier-portability rule in `testkit/queries.go`;
runner asserts top-k set membership across three surfaces via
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

- `hybrid/three_hit_kinds.jsonl` — three entries: hybrid positive (all three items in top-20), pure-semantic baseline (A+C only, differentiator asserted in Go), pure-lexical baseline (B+C only). Load-bearing SR-10.4 acceptance.

### 5. Topic recall (with summary) — PRESENT

- `chunking/topic_recall.jsonl` — pins `expected_chunks[0].topic_summary` byte-exactly against the deterministic fake-LLM output.
- `chunking/chunk_shape.jsonl` — chunk envelope constituent order + matched-constituent subset.

### 6. Recency bias on/off delta — PRESENT

- `recency/on_off_delta.jsonl` — `ordering=recency_delta`, lexical mode, TokenFreq. Runner (`testkit/queryrunner.go`) executes biased + unbiased legs and asserts every expected riser moves up in ordinal rank under decay.

### 7. Filter dimensions — mixed

Every dimension needs a positive and a negative case (PRD line 197).

| Dimension              | Positive                                                                                                | Negative                                                                                                        | Status  |
|------------------------|----------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------|---------|
| `source`               | `browse/source_positive_negative.jsonl` — `browse-source-positive-slackfake` (SourceSlackfake + sec-triage-ring narrow, ordering=set). | `browse/source_positive_negative.jsonl` — `browse-source-negative-unknown` (SourceUnknown, ordering=empty).      | PRESENT |
| Time range (`after`/`before`) | `browse/time_range_positive_negative.jsonl` — `browse-time-range-positive-full` (TimestampRangeStart..TimestampRangeEnd + sec-triage-ring narrow, ordering=set). Also `recency/time_range_noop.jsonl` for the SR-5.3 no-op. | `browse/time_range_positive_negative.jsonl` — `browse-time-range-negative-after-all` (TimestampAfterAll, ordering=empty). | PRESENT |
| `author`               | `browse/author_positive_negative.jsonl` — `browse-author-positive-sanjay` (AuthorSanjayNair, ordering=set across two scopes). | `browse/author_positive_negative.jsonl` — `browse-author-negative-unknown` (AuthorUnknown, ordering=empty).      | PRESENT |
| Ingest-attached metadata (`severity` on ItemInfraRedisFail; per-item `metadata_json`) | `browse/metadata_positive_negative.jsonl` — `browse-metadata-positive-severity-sev3` (matches ItemInfraRedisFail's ingest metadata). Also `annotation/key_parity.jsonl` (SR-1.6 provenance-independence). | `browse/metadata_positive_negative.jsonl` — `browse-metadata-negative-unknown-key` (MetadataUnknownKey, ordering=empty).                                                                                                         | PRESENT |
| Post-ingest annotation | `annotation/tag_positive.jsonl`, `annotation/empty_marker.jsonl`, `annotation/browse_and_scope.jsonl`, `annotation/semantic_with_tag.jsonl` | `annotation/negative.jsonl` — AnnotationTagUnmatched empty result. | PRESENT |

Fill CLOSED (t3.o7w.yr.sc.bw). Every dimension has a queries-tier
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
runs the identical entry on the CLI (JSON mode), MCP, and REST surfaces
and asserts identical IDs, order, and scores. `test/acceptance/cross_surface_equivalence_test.go`
holds the harness-level assertion. Coverage is therefore automatic on
every entry present in this document.

## SRD-introduced behaviors (SR-10.4)

### 10. Cursor round-trip across surfaces — PRESENT

Paginated entries (`pagination/browse_two_pages.jsonl`,
`chunking/dedup_cross_page.jsonl`) drive cursor issuance on one surface
and resume on another via `testkit/surfacerunner.go`'s cross-surface
walk. `test/acceptance/cross_surface_cursor_test.go` locks the
CLI→REST and REST→CLI equivalence explicitly.

### 11. Cursor rejection on malformed / version-mismatched token — PRESENT

Satisfying entries: `contract/cursor_rejection.jsonl` —

- `cursor-rejection-malformed-base64` — invalid base64 body, asserts
  `CursorErrMalformed` via `errors.As` on the returned `*core.CursorError`.
- `cursor-rejection-version-mismatched-v0` — hand-crafted `[0x00, '{',
  '}']` payload, asserts `CursorErrVersion`.

Schema extension (t3.o7w.yr.sc.bw): `OrderingCursorRejection`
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
validation — an exported testing seam added on this subtask),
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
- REST / MCP handlers — the `IsNaN` / `IsInf` branches in
  `internal/rest/handlers.go:144` and `internal/mcp/server.go:386`.

The RawHalfLifeDays field is a `*float64` so the loader deliberately
does not sanitise it — a future JSON encoding that supported NaN
sentinels could author a NaN entry without a schema change.

Also note: `core.QueryPage` does NOT reject invalid half-life at the
core seam (silently no-ops on `<=0`); the runtime rejection is a
surface-layer contract. The runner dispatches through REST for that
reason.

### 15. Recency no-op under explicit time range — PRESENT

- `recency/time_range_noop.jsonl` — semantic + full-corpus after/before, `ordering=recency_noop`, `half_life_days=1`. Runner asserts biased/unbiased envelope-ID identity.

### 16. Recency no-op under browse — PRESENT

- `recency/browse_noop.jsonl` — browse mode, `half_life_days=1`, scope-filtered. Runner asserts biased/unbiased envelope-ID identity.

### 17. Chunk-vs-constituent dedup across page boundaries — PRESENT

- `chunking/dedup_cross_page.jsonl` — TokenChunkPeak, k=1 paginated. Page-1 chunk envelope + page-2 SingleAlpha singleton; SR-5.4 within-page and across-page dedup pinned via `expected_chunks` constituent-co-occurrence sweep.

### 18. SR-8 failure matrix — PRESENT with documented exception

SR-8 lists five rows (embedder down, chunker down, tail down, upgrade in
progress, SQLite unavailable). Coverage today:

| Row                             | Queries-tier entry (t3.o7w.yr.sc.wu)                                        | Acceptance-tier                                                                                                |
|---------------------------------|-----------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------|
| Embedding backend down          | `failure_matrix/embedder_down.jsonl` (`failure-matrix-embedder-down`)       | `test/acceptance/status_embedder_down_test.go` + `queries_semantic_test.go` refusal assertions.               |
| Chunking backend down           | `failure_matrix/chunker_down.jsonl` (`failure-matrix-chunker-down`)         | `test/acceptance/status_chunker_down_test.go`; query path unaffected (asserted in same file).                 |
| Slack tail down                 | `failure_matrix/tail_down.jsonl` (`failure-matrix-tail-down`)               | `test/acceptance/status_tail_down_test.go`; gap-repair reconnect asserted in `gap_repair_test.go`.            |
| Upgrade in progress             | `failure_matrix/upgrade_in_progress.jsonl` (`failure-matrix-upgrade-in-progress`) | `test/acceptance/status_upgrade_in_progress_test.go` + the upgrade_*_test.go family.                          |
| SQLite unavailable              | — (documented exception below)                                              | `test/acceptance/status_sqlite_down_and_hang_test.go` — DOCUMENTED EXCEPTION, unit-tier only per E14 and the E16 amendment. |

Each queries-tier entry names its fault via a `testkit.FaultMode`
constant (`FaultModeEmbedderDown`, `FaultModeChunkerDown`,
`FaultModeTailDown`, `FaultModeUpgradeInProgress`) and pins the
per-surface status triple (query state + ingest state + reason
contract) plus the expected query behavior during the fault
(refusal-with-reason for the two query-down rows; a lexical query
that must SUCCEED for the two ingest-only rows). Schema extension
lives in `testkit/queries_failure_matrix.go` (`Fault`,
`ExpectedStatus`, `ExpectedQueryError` fields on `rawEntry` /
`QueryEntry`); loader validation asserts every not-operational
reason contains the pinned `availability.Reason*` constant so a
wording drift in `internal/availability/types.go` fails at load
rather than at the release-validation gate. Unit-tier proof of the
schema + shipped entries lives in
`testkit/queries_failure_matrix_test.go`.

Task-2 (`t2.o7w.yr.sc` runner wiring) is responsible for driving
these entries end-to-end: inject-fault → assert triple across CLI /
MCP / REST → execute query (refusal-with-reason OR success) →
remove-fault. Per design decision D4, execution happens inside the
main one-command release-validation suite; per D6, no re-
architecture of the runner surface is required — the failure-matrix
handler is an additive branch alongside the existing entry
dispatch.

> **Documented exception (per team-lead amendment 2026-09-17).** The
> SR-8 SQLite-down row is deliberately covered at unit tier only. E14
> established that faulting the DB underneath a live binary is
> impractical, and the acceptance test above uses the fault-sidecar
> infra (`testkit/faultsidecars.go`, `testkit/dbfault.go`) to prove
> the row's contract at the seam level. The failure-matrix category
> reads PRESENT with this exception, never silently on 4/5 coverage.

## SR-10.1 test-file literal violations

`testkit/lint_test.go:TestSR10_1_NoCorpusLiteralsOutsideTestkit` sweeps
every `*_test.go` outside `testkit/` for corpus literals (external IDs,
channel names, author handles, distinctive first-40-rune text fragments,
and every `AllAnnotationTagLiterals` entry). The lint enforces itself
mechanically; a violation fails the build and names the offending file
and line.

At the time of this audit (2026-09-17, post-E15):

- The lint is green (no violations across `cmd/`, `internal/`, `test/`).
- No hand-maintained deny-set exists; the deny-set is derived from
  `AllItemExternalIDs`, `AllChannels`, `AllAuthors`,
  `AllAnnotationTagLiterals`, and the loaded corpus text — so corpus
  edits update the lint automatically.

If a downstream fill subtask (`t3.o7w.yr.sc.bw / .wu / .fb / .g1`)
authors a new queries entry that references a new external ID, tag, or
key, the corresponding constant must be added to `testkit/constants.go`
and (for tag-shaped literals) to `AllAnnotationTagLiterals` so the lint
catches any hand-typed literal in downstream tests. This is a
mechanical rule, not judgment — the lint enforces both directions.

## Deferred corpus fill

Two corpus channels were considered by this audit and deferred:

1. **≥110-message homogeneous channel (`bulk-noise-fanout`)** — LANDED
   in `t3.o7w.yr.sc.bw` via **option (a): Load-tier opt-in**.

   Chosen option (a) was the audit's Load-tier opt-in path:

   - New embedded FS `testkit/testdata/corpus_optional/` (see
     `testkit/testkit.go`'s `corpusOptionalFS` / `corpusOptionalDir`).
   - `bulk-noise-fanout.jsonl` — 110 items in scope
     `ChannelBulkNoiseFanout`, authored by `AuthorOrionMatsuda`, each
     carrying `TokenBulkNoiseSentinel55`. Timestamps sit strictly
     AFTER `TimestampAfterAll` so no legacy time-range test picks
     them up when the caller opts in.
   - New `Options.IncludeOptionalChannels []string`. Default (nil)
     leaves the corpus byte-identical to the pre-E16 population — no
     unit-tier test needs a fix.
   - Bidirectional drift enforcement runs against
     `AllOptionalChannels` / `AllOptionalItemExternalIDs` only when
     the caller opts in.

   Rationale for option (a) over option (b): the 5 affected unit
   tests would each need per-test scope narrowing to survive a
   >MaxK corpus, and future contributors would keep tripping on the
   same invariant. Isolating the fixture behind an opt-in keeps the
   unit tier's "≤MaxK candidate pool" mental model intact while
   making the contract entries deterministic. The amendment's
   "release-tier full-corpus load must include it" requirement is
   satisfied by `test/acceptance/queries_contract_test.go` which
   opts in explicitly — the load path that runs the SR-10.4 gate
   entries is the release-tier load.

   **Hand-off contract for `t3.o7w.yr.qt.3y` (Task 2 runner).** The
   release-validation corpus loader (Task 2's `LoadAndDrainCorpus`
   or its equivalent) MUST pass `AllOptionalChannels` through to
   `testkit.Options.IncludeOptionalChannels` (or otherwise ensure
   every channel in `AllOptionalChannels` is present in the loaded
   store). A release run that skips the opt-in leaves the SR-5.4
   default-cap and per-request-override entries with a candidate
   pool below 100 — the max_total_cap ordering would then FAIL
   loudly (total delivered != expected_total=100), not silently
   pass; still, the contract belongs on-disk here so the hand-off
   is machine-visible.

2. **≥90-day timestamp-spread channel** for category #6 (recency
   delta swap). Not required today: `recency/on_off_delta.jsonl`
   already asserts the swap using ItemAlphaFreqTriple (2027-01-13,
   TF=3) vs ItemAlphaFreqSingle (2027-01-14, TF=1) with
   `half_life_days=1`. The 1-day gap is sufficient — the ticket's
   "≥90-day" figure was a design starting point, not a hard
   requirement. `t3.o7w.yr.sc.g1` can either extend the existing
   entry into a full ranking-delta pin or, if a wider timestamp
   spread is needed for a real-embedder swap, revisit the corpus
   fill then.

The ≥90-day timestamp-spread channel remains deferred (not needed
today per the note above).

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
| 18 | SR-8 failure matrix                          | PRESENT with documented exception (four non-SQLite rows shipped in `failure_matrix/`; SQLite-down unit-tier only) |
