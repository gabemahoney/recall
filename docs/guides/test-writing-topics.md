# Test writing: Topics

The rules for Topic tests (`recall topic ...` and the `recall_topic_*`
tools), beside [test-writing-guide.md](test-writing-guide.md) and
[test-writing-contracts.md](test-writing-contracts.md), which also apply. The
design is in [topics.md](../architecture/topics.md).

The runner, request-field, decoded-result and fixture inventory is the
`testkit` package comment ([testkit/doc.go](../../testkit/doc.go)) and the
header comment of each `testkit/topic*.go` fixture file; the tests
themselves are the record of what is covered. This file gives the rules for
using them.

## Surfaces and runners

- **Both surfaces go through the shared Topic runners.** Run a request with
  `RunTopic` and compare with `CheckTopicEquivalence`, declaring the caller
  as a `SurfaceCaller`. Build every argv and tool spelling from the shared
  operation and parameter tables (`TopicOperations`, `TopicParamSpellings`),
  never by hand. Use `RunCLITopicTable` for exact table text and
  `RunMCPTopicRaw` for explicit wire spellings.
- **Results are checked against the public contract.** Assert exact write
  key sets, one ordered state outcome per supplied item (duplicates
  included), and CLI text and JSON equal to MCP text and structured content
  on HTTP and stdio, with the shared key sets and state-only outcome
  builders. Never infer a historical effect from a successful state result.
  The oracle is
  [topic-overview.md, Topic write results and retries](../reference/topic-overview.md#topic-write-results-and-retries).
- **Current-state results need independent state checks.** Verify exact
  durable keys, values, key order and usage before a repeat could repair a
  broken first commit. Cover unchanged repeats (no extra values, key changes,
  usage charges or embedding work), current-key deletion, recreation and
  reassignment, owner and admin isolation, alias conflicts, last-key
  refusals, per-input missing-target `not_set`, last-value deletion and
  repeated removal of the addressing alias. Merge confirmation covers the
  retained deferred, retired inline and cleaned deferred sources. Compare
  concurrent results and final state with a valid complete serial order.
- **MCP argument bytes are preserved before transport.** `RunMCPTopic` and
  `StartTopicMCPCall` use the shared encoder in `testkit/topic_raw_args.go`,
  because ordinary JSON encoding repairs invalid UTF-8 before the server can
  validate it. Exact argument JSON (a lone surrogate escape) goes through
  `RunMCPTopicRaw` with the raw builders; each raw case has an equivalent
  CLI request with the decoded bytes written out by hand.
- **Retries use the shared six-write cases and observed commit phases.**
  Reuse `TopicRetryCases` and the owned write controls
  (`testkit/topic_retry_fixture.go`). Every initial case changes live state.
  Observe a selected `visible_commit` boundary before killing serve: before
  commit leaves the original state, after commit shows the expected durable
  state before the reply. Transport loss alone proves neither phase, and
  `state_confirmation` cannot prove a mutation commit. A retry makes two
  upstream attempts with unchanged arguments and caller declaration; two
  failures return unavailable with no third attempt; ordinary refusals and
  caller cancellation get one attempt. Keep request-end cancellation tests
  for all six writes, with reads outside that set. Never enable the controls
  in timing or lock measurements.
- **Paged reads (get, list, owners, search) use the paging helpers.** Paging
  parameters are pointers made with `TopicKArg`, `TopicMaxTotalArg` and
  `TopicCursorArg`, so absent differs from explicit or empty. Follow a chain
  with `MatrixDeployment.TopicPages` or `TopicChainItems`, never a loop of
  your own, render expected rows with the item helpers, never a literal,
  and compare each page's two surfaces. Seed populations from
  `testkit/topic_read_fixture.go`; largest-page cases start them
  sequentially and keep the `MaxK`/`MaxK+1` checks and a complete second
  page on both surfaces.
- **Query-log rows use `testkit/querylog.go`.** Both `Operation` and
  `TopicParamsJSON` are SQL NULL on message rows. Count with the
  whole-table counters so atomicity checks catch orphans; force a real
  companion-write failure with `BreakTopicQueryLog` (`DBFault` tests
  availability, not a failed log insert). Assert row pairs, NULLs, no
  `query_results`, unchanged outcomes and privacy-safe diagnostics. The
  design is
  [topics-bindings.md §24](../architecture/topics-bindings.md#24-query-logging).

## Fixtures and literals

- **No literals outside `testkit/`.** No Topic key, alias, value, owner,
  query word, size or limit literal in a test file: take them from the
  testkit Topic fixtures, and use `testkit.TopicsConfig*` for `topics.yaml`.
  Sizes are derived from core's and the store's constants, never written or
  recomputed in a test. Run-time values (an owner or flag name proving an
  absence from a log) come from a generator. No inline YAML or JSON.
  Distinctive fixture literals are registered in `AllTopicFixtureLiterals`.
- **Only the text test spells the add texts.** `testkit/topic_add_texts_test.go`
  spells the add texts and figures; other tests compare against core's
  constants. Catalogue texts are asserted byte for byte through core's
  constants.
- **Each family takes its own fixtures.** Add inputs come from
  `testkit/topic_accept_values.go`, `topic_parity_add.go` and `topic_bulk.go`;
  500/501 cases (counting duplicates, no-ops and missing targets) from
  `TopicAddCallLimitCases` and `TopicAliasCallLimitCases`; search words,
  seeds and tie sets from `testkit/topics_fixture.go`; alias keys, scenarios
  and CE-23 pairs from `testkit/topic_alias_fixture.go`; worker populations
  from `TopicWorkerBounds` and `TopicWorkerFailureValues`; mixed add/delete
  race populations from `TopicMixedRacePopulation`, preserving every request
  class and both surface assignments.
- **Keep Topic fixtures apart** from `testkit/topic_summary_fixture.go`: a
  Topic is unrelated to a chunk's `topic_summary`.
- **The isolation script is data.** `testkit/topic_isolation_script.go`
  defines each owner's steps and derives their expectations. Core tests keep
  the full store-boundary population; `TopicIsolationAcceptanceScripts`
  uses `DefaultMaxTotal+1`, retaining every step, four get pages,
  budget-ending searches and semantic/hybrid continuations. Extend the
  script (its header says how), never copy a step into a test.

## Deployments, roster and matrix

- **The availability fixture is a connector deployment.** Start it with
  `testkit.StartStatusDeployment`, never `testkit.Load`, which is open mode,
  where every Topic call is refused. The chunker is down by default. Call
  `MatrixDeployment.SeedUpgrade` after serve has started, because a row
  present at start is cancelled. Run `recall query` as an accepted caller or
  admin: the caller gate runs before the availability gate.
- **Expectations come from the roster.** Each `CallerRosterEntry` carries its
  Topic expectation per deployment state (`TopicDeploymentStates`), so a test
  compares a row's outcome with the roster, never a literal. Read and write
  identity matrices keep the full enforced roster; other deployment states
  select representative caller classes with `topicStateRoster`
  (`test/acceptance/topics_identity_test.go`); config-error deployments use
  CLI only. Keep the complete search roster. Repeated before-and-after
  owner-usage observers use served MCP when available, otherwise CLI.
  Mutations and dedicated usage parity exercise both surfaces wherever
  served.
- **Fixed choices.** Owners are the named fixture owners and the placeholder
  roster; refused callers are the roster's not-recognized entries and an
  undeclared caller. The database probe going down is tested where a fault
  can be injected (serve's closure and the store), because the real binary
  has no seam for it. A test that reads the invocation log starts its
  deployment with `MatrixOptions.QueryLog`. A visibility-settings test keeps
  `human_callers` fixed. Seed usage with the usage-only owner seed
  (`testkit/topic_usage_seed.go`), in its state-directory form after serve
  started for a served deployment.

## Waits, holds and clocks

- **Wait on observable state, never a fixed sleep.** Use the helpers in
  `testkit/topic_state.go`, `topic_pause.go` and `topic_embed_fixture.go`;
  they poll under `TopicPauseWaitDeadline` (30 seconds) and name what they
  last saw. Pass completion uses `WaitTopicPassesDone`, which needs both the
  model list empty and the stale note clear, under its three-minute backstop.
  Every call and wait runs under a bounded context.
- **Wait for the right drain.** `WaitTopicEmbedded` (zero pending and
  failed) does not prove a stale-key or upgrade backlog drained. Key-change
  completion waits for the caller's public `awaiting_reembed` with
  `WaitTopicAwaitingDrained`; an owner waits only for its own drain.
  `WaitTopicReembedded` requires a present phase with zero counts; an absent
  phase never means an empty backlog. Call `WaitTopicMessageUpgrade` before
  an assertion that needs an active upgrade: HTTP readiness does not
  establish one. Served tests assert drained outcomes and never seed
  duplicate vectors over worker-produced state.
- **A test that compares lexical scores waits first.** Staged values and
  purge-pending rows count in the owner's statistics until published or
  purged ([topics-search.md §21](../architecture/topics-search.md#21-lexical-matching-and-scoring)),
  so wait for staged writes and clean-up to finish. Compare served
  semantic or hybrid pages only after the relevant embedding drain: the
  message-separation check waits for actual worker vectors, not seeded
  ones, and the isolation script waits before every semantic or hybrid step.
- **Consistency checks run with no writer.** `CheckTopicConsistency` fails
  unless usage equals the totals recomputed from live values and keys, no
  row lacks its Topic record and no clean-up is outstanding. Run it with no
  writer running (serve's embed worker included): unless embedding is held,
  wait for zero pending, failed and awaiting counts, then
  `WaitTopicCleanupDone`, then check, because a re-embed can empty a chunk
  after clean-up looked done.
- **Holds use the seams, never sleeps.** Hold clean-up with
  `TopicCleanupHoldFile` (the sweep is never held, and a clean-up hold does
  not hold embedding); hold a staged write with the pause seam
  (`SetTopicPause`, which makes the test serial); hold pending embedding with
  the one-shot CLI and no serve, a fake TEI outage, or `NewTopicEmbedPause`.
  There is no worker-pause seam. For status equality across a merge's
  completion, hold embedding at an observed committed state and keep it
  held through both read phases.
- **Clocks are stepped, never waited.** Batch-spacing tests install a fake
  `Clock` with `SetClock` and the store's sleep seam (`SetSleep`), starting
  from `TopicStoreClockBase`
  ([topics-bounds.md §15](../architecture/topics-bounds.md#15-batch-spacing)).
  Lease-expiry tests step the store clock past the lease period (or back
  more than two periods), or give a launched process a short period through
  `RECALL_TOPIC_LEASE_TTL_MS` (`testkit.TopicStoreShortLeasePeriod`) and
  poll for the expiry. Retry due times step the store clock (just before and
  at due), outage re-probe backoff and the 10-second phase check interval
  step the worker clock; `TopicEmbed.Round` and `TopicEmbed.Check` run one
  synchronous round or check. `TestTopicsUpgrade_FailedRetrySuccess` uses
  short retry/checker timers and holds the incoming-model attempt before its
  outcome until failed-phase assertions finish: another refusal itself
  counts as the required attempt. The seams and their defaults are listed in
  [serve.md, Test seams](../operator/serve.md#test-seams).
- **Served timing overrides are explicit.** Use `TopicBatchSpacingEnv`,
  `TopicRetryInitialEnv` and `TopicReembedCheckEnv` from
  `testkit/topic_embed_fixture.go` with `MatrixDeployment.SetEnv` while
  stopped, or `ServeOptions.Env`. Set spacing before the first committed
  batch and retry timing before the first failed outcome; restarts retain
  the deployment's entries. `HermeticRecallEnv` strips inherited overrides.
  Concurrent served work uses `TopicServedBatchSpacing` (101 ms), above the
  pinned SQLite busy handler's 100 ms maximum re-poll. Use
  `TopicSetupBatchSpacing` (25 ms) only for serial in-process setup without
  competing writers. Release, fairness and CLI contention measurements keep
  the default 150 ms spacing; the reclaim test's children do too.

## Store tests and transaction records

- **Store tests seed through the `TestOnly` entry points** (test-only, no
  production caller; forms and limits in `internal/store/topic_seed.go`)
  and take placeholders from the `TopicStore*` fixtures. Key-version guard
  cases use `TestOnlySeedTopicKeyVersion`; races with real key changes
  belong with those operations' tests. Outside `internal/store`, never query
  the stage, owner or state tables from a test: read them through the
  read-only helpers in `testkit/topic_state.go`.
- **Every Topic store test installs the record hook.** Call
  `testkit.RecordTopicTx(t, s)` right after opening the store. At cleanup it
  fails the test on any violation of the limit checks `topicTxLimitChecks`
  lists in `testkit/topic_txlog.go` (the read bound, row budget and vector
  cap among them); assert none of these by hand. It does not check holds
  or batch spacing: a test that wants them applies
  `CheckTopicTxHolds` or `CheckTopicTxSpacing` itself. Prove bounds from the
  transaction record, never from counts the test computes.
- **Every launched Topic process records `RECALL_TOPIC_TX_LOG`.**
  `testkit/topic_launch.go` gives each serve and CLI child one test-owned
  record file and fails the test on any limit or batch-spacing violation
  at cleanup. Automatic checks follow explicit deployment spacing; direct
  `CheckTopicTxSpacing` and `CheckTopicTxUntagged` calls pass
  `TopicBatchSpacingForEnv(d.Env)` for an opted-in deployment. Omission keeps
  the strict 150 ms default; invalid expectations fail.
  Holds remain recorded. The served pass restart regression
  (`TestTopicsPasses_UpgradeKillAndNormalRestart`) also applies
  `CheckTopicWorkerTxBounds` to its `worker_write` records: at most
  `worker.TopicEmbedMaxInputs` (32) value reads, three times that many
  budgeted changed rows (96), and 32 vector delete and insert statements
  each, including zero-row deletes. These work bounds include rolled-back
  attempts. Its `TopicWorkerTxGrossHoldLimit` (5 seconds) catches gross
  regressions under shared-host scheduling; it is no performance target.
  Release hold checks retain the strict 250 ms `TopicHoldLimit`. The record's
  contents are in `internal/store/topic_txrecord.go`.
- **A new Topic statement gets a plan case** in
  `internal/store/schema_plan_test.go` that references the production SQL
  constant, never a copy. Bounded streams (purge's candidate stream, mark
  and stage-reference clearing) must use indexed branches without
  materialization or a temporary B-tree; negative cases still reject real
  table scans when a table and a coroutine reuse an alias.
- **Purge and batch bounds count examined candidates, not deleted rows.**
  Charge every raw candidate (protected rows and duplicates included) in
  `ValueRowsRead`; prove live-source growth adds no candidate work and that
  rechecked seeds progress through a protected prefix. Assert actual
  examined counts and eventual exact reclamation, never that a productive
  batch fills its allowance. The limits are in
  [topics-remove-cleanup.md, Batches](../architecture/topics-remove-cleanup.md#batches).
- **Store KNN tests assert the selected form** (`TopicKNNPage.Form`) as well
  as exact results.
- **Lexical equivalence is checked by exact bits.** Store tests of the
  lexical read live in `internal/store/topic_lexical_test.go`; plan tests
  capture the statement the production read dispatches. Scoped, across-Topic
  and direct-path results are compared with the frozen SQL oracle in
  `topic_lexical_legacy_test.go`, and `recall_bm25` with native `bm25` on the
  shipped WASM bundle, by exact score bits and independently derived cursor
  boundaries, so a missing candidate cannot hide behind a resume from the
  new query's own results. Keep native occurrence enumeration independent of
  the optimized scorer.
- **Dependency pins name the dependency and the required rework.** Follow
  `TestVec0RowidsShadowTableMirrorsRowKeys` in `internal/store/vec_test.go`;
  run pins through `store.Open` with the shipped SQLite WASM bundle.
- **The background read-only checks exception is proved from raw work.**
  Follow
  [topics-bounds.md §14](../architecture/topics-bounds.md#owner-scoped-background-read-only-checks):
  assert exact per-owner `ValueRowsRead`, a writer committing while the
  snapshot stays open, and a held owner lease blocking neither. Only
  `worker_selection_read` and `phase_check_read` records with every
  read-only fact intact are accepted; write checks stay strict.

## Staged writes, input limits and merges

- **Public input limits and store thresholds are separate.** Public calls
  stay within core's supplied-item and byte limits; the store's count
  thresholds are lower-level fixtures that never authorize an over-limit
  public call. Over-limit public lists, and oversized original lists, are
  whole-call refusal cases with no visible mutation. Assert byte-before-count
  and count-before-item-size and embedding precedence, on CLI, HTTP MCP and
  stdio MCP. Keep the 500 × 1 KiB and 256 × 4 KiB acceptance cases.
- **Bulk setup uses bounded calls or store seeds** (`TopicValueBatches`,
  `SeedTopicsThroughCore`, `TopicAliasFullSetOf().Batches`). No helper
  supplies multi-call atomicity, and chunked setup never stands in for a
  staging, lease or clean-up lifecycle proof.
- **Staged writes use the permitted read-bound fixtures.** A staged add,
  remove or alias add uses `SeedTopicReadBoundSplit` or
  `SeedTopicAliasReadBound` with a request within both public limits.
  `SeedTopicHashCollisions` puts one bucket past the bound, so it never
  proves a successful staged remove. Hold before publish and prove, from the
  transaction record and the reads, that no read, count, key version, key
  document or usage shows the stage. Compare whole results, errors and final
  key order, document and usage with the same inline call.
- **Across processes,** use the `testkit/topic_bulk.go` helpers (a killable
  CLI child, an MCP call that does not wait, a droppable HTTP session) with
  the pause seam and a lease period from `TopicBulkLongLeasePeriod` or
  `TopicBulkKilledLeasePeriod`. Observe a killed holder's lease immediately
  after the kill. For a killed merge, after expiry and the waiting writer's
  result, verify both original Topics' complete contents plus exactly the
  waiting write, then check consistency.
- **Remove and delete counts are named.** Use the inline and deferred counts
  in `testkit/topics_fixture.go`, the vector forms when a current model
  exists (every served fixture with a resolved embedder has one), and the
  listed-model boundaries for listed models. Assert the outcome from the
  transaction record. Deferred-purge tests poll the state and records
  under a deadline; never repair a production counter to pass.
- **Merges compare whole results.** Use the named merge counts and
  `TopicMergeCollapseSet`. A staged merge's outcomes, counts, positions,
  keys, key documents, versions and usage equal the single-transaction
  form's on both core entry forms. Above the shared source-plus-probe read
  bound a merge signals staging, even below the live-source threshold.
  Outstanding-move tests compare reads before and after completion and
  across a reopen; acceptance reads across an outstanding move compare whole
  snapshots with clean-up held, then the same reads after clean-up and
  `CheckTopicConsistency`. Full bulk snapshots use `K=core.MaxK` and
  `MaxTotal=math.MaxInt64` and compare both surfaces on every page; keep
  the dedicated small-page and deferred-cursor tests. Foreground completion
  moves an in-flight mark intact with stage and lease state unchanged;
  clean-up leaves values with staging references in place and protects
  finished leased stages. Test both modes and their interleaving.
  Concurrent merge tests compare results and final state with both serial
  orders. Surface merge bounds use the CE-18 scenario
  (`TopicMergeBoundScenario`) at default and each lowered cap.

## Embedding, models and passes

- **Semantic seeds use the production embedding text.** Seed live values'
  vectors through `SeedTopicVectors` or `SeedTopicVectorsStateDir`
  (`testkit/topic_vectors.go`), never hand-built vector text or a
  hand-written embedding-state record.
- **Reach model state through production transitions** (normal start,
  upgrade start, phase start and end, abandonment).
  `Store.TestOnlySeedTopicEmbeddingState` is only for records those paths
  cannot produce (pass progress, a former model already off the list), with
  progress positions from `testkit/topic_model_fixture.go`; never write
  state-record SQL. Failed values come from actual worker outcomes with the
  fake's refusal controls, never hand-written failed rows.
- **Key-change tests share one catalogue.** Take the successive aliases, the
  refusal-marked alias and the multi-batch population from the
  `TopicKeyChange*` fixtures in `testkit/topics_fixture.go`. Prove final-key
  coalescing with `TopicScoreTwin` (`testkit/topic_score_twin.go`): with the
  deterministic fake, the changed owner's per-value scores equal a fresh
  admin-created owner's on both search surfaces. Prove a failed re-embedding
  later succeeds in process, by clearing the refusal and stepping the store
  retry clock.
- **Drive Topic upgrade tests through a real message upgrade,** following
  `TestTopicsEmbedding_UpgradeResumeFlipAndCancel`: the named upgrade models
  from `testkit/upgrade_embedder.go`, the config model and fake-model
  environment agreeing on each start, and the engine held before its flip
  (`upgrade.PauseBeforeFlipEnvVar`). No test expects a Topic phase after a
  cancelled upgrade or a reverted resume.
- **Test homes.** Embedding work selection, outcome writes, retry times and
  phase status partitions belong in `internal/store/topics_test.go`; worker
  loops, scheduling, holds, restart and stop in `internal/worker`; runtime
  wiring in `internal/serve`; whole served phases in
  `test/acceptance/topics_upgrade_test.go`; served pass upgrade and
  mid-pass kill in `test/acceptance/topics_passes_test.go`; embedder-down
  rows in the one operation table of
  `test/acceptance/topics_embedding_test.go`, which keeps the
  no-resolved-embedder binary case beside the outage cases.
- **Worker gate checks.** Run `GateTopicInputViolations` explicitly through
  `CheckGate` in addition to the fairness checks in `GateTopicChecks`. Keep
  Topic progress beside message wait-bound checks, and assert each gate
  handle completes when the embed returns, before a probe or outcome write,
  on cancelled and panicking exits too. Check each serve launch's gate log
  separately: sequence numbers restart with the process.
- **Worker lifecycle tests** tell the checker timer from the poll and
  outage-backoff timers, prove no early check, and prove checks run while
  gate admission, embedding, probes or availability block processing. Stop
  joins all loops before the store closes.
- **Phase-end guard tests** call `Store.CheckTopicReembedPhase` and
  `Store.EndTopicReembedPhase` separately with a superseding start between
  them, never by timing a race. Prove both blocking predicates and the
  removed or deleted exclusions. A successful end changes only the phase
  and spacing bookkeeping, and is one committed, spaced `TopicTxPhaseEnd`
  record kept apart from read-only `TopicTxPhaseCheck` records.
- **Vector-pass tests prove partial-row durability at each commit.** Close
  and reopen the real store after a partial commit and assert
  last-completed-row progress, exact actual deletes and preservation of
  current vectors and live reads. Assert exact totals and per-batch bounds
  without assuming a fixed batch count. Cover large absent and sparse model
  lists, including a protected current-model key inside the obsolete keys'
  range; absent models cause no per-model SQL probe sequence. Exercise an
  expired work guard through the test seam with the spacing clock fixed: a
  batch still makes an actual deletion or finishes an absent prefix before
  stopping. A productive batch can cover no row (`RowsCovered == 0`), so
  the loop continues on `DidWork`. A served kill confirms an unfinished
  committed prefix first, and the restart logs removed and remaining
  obsolete vectors, restart-to-completion time and measured rate.
  Vector-row counts prove deletion, not file-size reduction.
- **Lock regressions use synchronization, not latency.** Cache-work and
  checkpoint-boundary tests (`internal/store/vec_test.go`,
  `topic_checkpoint_test.go`) use bounded contexts and controlled VFS
  blocking; they do not prove the wall-clock hold ceiling.

## Timing exceptions and measurements

Untagged tests make no latency assertion except these explicit,
user-requested regressions. Each times only the production call or recorded
transaction, with a generous backstop that is no performance target, and
reports measured times on the ticket, never as a tracked claim:

- `TestTopicEmbedWork_RemovedCapProgressAndReadFacts` and
  `TestTopicReembedCheck_RemovedPrefixFindsBothBlockersAndNoBlocker`
  (`TopicEmbedPerformanceBound`, 10 seconds);
- `TestTopicsEmbedding_CLIReadsDuringVectorReclaim`
  (`TopicVectorSpaceCLIReadBound`, 10 seconds per concurrent CLI read
  overlapping a committed compaction);
- the served pass restart's gross hold backstop above;
- the startup schema scaling regression
  ([test-writing-guide.md, Startup schema scaling](test-writing-guide.md#startup-schema-scaling)).

Opt-in measurements are skipped unless their variable is set and need no
sidecars:

- `TestTopicEmbedBacklogFullShapeMeasurement`
  (`internal/worker/topic_backlog_measure_test.go`):
  `RECALL_TOPIC_BACKLOG_MEASURE=windows` samples early, middle and late
  progress; `drain` processes every value. A phase-drain test budget is sized
  at least 1.5 times a measured full completion; sampled projections cannot
  set it.
- `TestTopicLexicalLocalPerf`, run serially in the scheduler with Go 1.26
  and identical commands and resources on compared bundles:

  ```sh
  RECALL_TOPIC_LEXICAL_PERF=release-shape go test ./internal/store -run '^TestTopicLexicalLocalPerf$' -count=1 -v -timeout=30m
  RECALL_TOPIC_LEXICAL_PERF=single-topic go test ./internal/store -run '^TestTopicLexicalLocalPerf$' -count=1 -v -timeout=30m
  ```

  `release-shape` (seven owners, 175,000 values) fails when p95 exceeds
  120 ms for idle store lexical reads, 200 ms for concurrent store or logged
  core lexical reads, or 1 s for either hybrid store leg; each concurrent
  window must prove both workers progressed and validate the final gate
  record. `single-topic` is diagnostic only. Neither establishes end-to-end
  performance; the real release gate remains required
  ([topics-bounds.md §26](../architecture/topics-bounds.md#26-performance-targets)).

## Release Topic tests

- **Use the shared release fixtures.** `ReleaseHarnessOptions` feeds the
  same fixture writers as `ServeOptions`; `BeforeStart` seeds only
  test-owned state, and `RestartTopicReleaseServe` never repeats it. A
  caller-supplied `StateDir` keeps its caller's cleanup ownership. Take
  populations, queries and targets from `testkit/topic_release.go`, the
  performance dataset (`testkit/topic_perf_dataset.go`) and the write-lock
  dataset, never a private workload; build datasets with no raw SQL, manual
  model-state write or live-embedder construction.
- **Ranking failures escalate.** Every target ranks before any control on
  both surfaces. Keep failing ranks and scores; never move query words into
  values or push controls away to pass.
- **Freshness is measured on settled evidence** against the targets in
  [topics-config.md, How Topics share the embedder](../operator/topics-config.md#how-topics-share-the-embedder).
  Time an owner's own
  within-Topic search from add return until the target appears and
  `not_yet_searchable` is zero, then compare the settled page on CLI and
  MCP; comparing two changing pages races the worker. Measure the added
  value in a separate fresh Topic under an existing owner. Gate windows keep
  overlapping batches and stretches whole, never clipped. Background probes
  return observations and errors (never `Fatal`) and are cancelled and
  joined on every exit. A nonempty pending queue alone proves no concurrent
  message work.
- **Mutation samples are proved.** Each of the six timed mutation types has
  independent exact before and after key, value and usage snapshots outside
  the timed RPC, and no-op samples are rejected. Destructive samples are
  restored outside the timed window, with serve stopped.
- **The full workloads stay full.** The write-lock test keeps its complete
  populations: bulk populations set up through bounded calls, oversized
  original lists as atomic refusals, permitted read-bound staged mutations
  with a killed-lease sweep, four full-owner key-change rounds, global
  three-in-four removal, independent full-scale phase-end and steady-start
  passes, and non-live stale current-model vectors. Never reduce a
  population to fit a deadline.
- **Concurrent message queries keep their own deadlines.** Stopping the loop
  joins its in-flight call before closing the session; a fixture deadline
  never counts as a query failure, while real query, timeout and close
  errors still fail.
- **Deadlines are derived, not guessed.** `TopicLockFixtureTimeout`
  (`testkit/topic_fixture_budget.go`) derives the write-lock fixture's
  safety deadline from the workload's batches, spacing and full hold with a
  1.5× margin, and its regressions check the arithmetic and that the outer
  release timeout covers it. The phase-drain wait is
  `TopicReleasePhaseDrainWait`; other startup and progress waits keep
  `TopicReleaseUpgradeWait` and `TopicPerfWait`. Calls that must outlast the
  ordinary backstop pass their budget through `CallTopicTimedWithTimeout`.
  None of these is a latency assertion, and none changes the foreground
  freshness targets.
- **Run only through the release gate.** Topic release timing tests run only
  through the `Makefile`'s release gate after its pre-flight and the
  long-suite disk pre-flight
  ([engineering-best-practices.md, Requirement B](../architecture/engineering-best-practices.md#requirement-b--pre-flight-disk-check-before-a-long-suite)),
  never overlapping other release timing work on the shared embedder, under
  [release.md, Validate that exact commit](../release.md#2-validate-that-exact-commit).
  Compilation and vetting prove no freshness or ranking result. Measurements
  go only in external run records; an unperformed measurement stays
  explicitly unperformed. On failure, keep the test-owned state and logs for
  investigation, then remove them.

### The full-scale seeded write-lock regression

`testkit/topic_lock_seeded_test.go` runs seven owners and 175,000 live values
with seeded vectors through every pass, on a stopped store with no
sidecars, and asserts the 250 ms hold ceiling. It establishes neither real
inference behaviour nor performance under the release load, and cannot
satisfy the real-model release gate. Run it separately from the release
gate, after the long-suite disk pre-flight:

```sh
go test -tags release ./testkit -run '^TestTopicLockDataset_SeededFullScalePassesAndPurge$' -count=1 -v -timeout=3h
```

It reserves its full projection above an 8 GiB free-space floor and enforces
the 70% host disk watchdog. On a scheduler with shared Docker filesystem
usage, prefix the command with
`RECALL_TOPIC_SEEDED_DISK_POLICY=scheduler-reservation` to treat 70% as an
alert; this applies to this regression only.

## Shared tables

Every new Topic operation or search mode joins the shared tables: the
identity matrix and the parity test (`test/acceptance/topics_identity_test.go`,
`topics_parity_test.go`), the error-tier table, rejection redaction
(`invocation_log_cli_rows_test.go`, `mcp_invocation_log_test.go`,
`mcp_stdio_dispatch_test.go`), the never-exposed sweep
(`secrets_never_exposed_test.go`), the query-log table
(`topics_logging_test.go`) and every loop over `mcp.Tools()`, plus the
pagination, cross-surface cursor, admin, caps, keys-and-values, bulk and
isolation tables that apply. Operation-specific cases go in the operation's
own acceptance file (search in `topics_search_test.go`, alias add, alias
remove and merge in `topics_aliases_merge_test.go`, merge thresholds and
held stages in `topics_bulk_test.go`).
