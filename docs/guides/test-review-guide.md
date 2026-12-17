# Test review guide

recall's checklist for reviewing test changes. Writing conventions live in
[test-writing-guide.md](test-writing-guide.md).

## Checklist

- [ ] **Right tier.** No real-backend, GPU, or release-state dependency in
      untagged tests; anything needing real sidecars carries
      `//go:build release` or `//go:build integration`.
- [ ] **No live sidecar.** Every recall process and in-process runtime a
      test starts runs with `RECALL_TEI_ENDPOINT` and
      `RECALL_LLM_ENDPOINT` on `testkit.ClosedSidecarEndpoint`
      (`testkit.HermeticRecallEnv`, the one child-environment builder;
      `testkit.ClosedSidecarEnv` for an environment built from scratch;
      `testkit.SetClosedSidecarEnv` or `cmd/recall`'s `TestMain` in
      process). A new process-launching helper builds on
      `HermeticRecallEnv` rather than copying its strip and pin, and runs
      `testkit.CheckSidecarEnv` or `testkit.RequireSidecarEnv` on the
      child's final environment, so it refuses a child whose endpoint is
      unset, empty, or on port 8080 or 8081 (release- and
      integration-tier builds are exempt from the port rule only). A
      test launches `recall supervise run` only through
      `testkit.NewSupervisorHarness` or the respawn-loop kit
      (`testkit.NewRespawnLoopKit`), which also check the supervisor
      config's sidecar ports, subject only to the
      [explicit-state off exemption](test-writing-guide.md#untagged-tests-never-reach-a-live-sidecar)
      for config-derived endpoints. Final-environment checks still apply.
      A test that wants a sidecar points
      the variable at a testkit fake; none sets either variable to empty,
      and none binds or dials port 8080 or 8081; see
      [test-writing-guide.md](test-writing-guide.md#where-tests-live).
- [ ] **Uses testkit.** Shared harnesses/fixtures/factories instead of
      copy-pasted setup; new reusable setup was promoted into `testkit/`.
- [ ] **No corpus literals.** Scope: the testkit acceptance
      corpus. Corpus references go through testkit named constants.
- [ ] **Core reads pass `testkit.OpenVisibility`.** In-process calls to
      core APIs taking a [visibility decision](../architecture/read-path-visibility.md#2-fail-closed),
      when open access is intended, pass
      `testkit.OpenVisibility`, not an ad hoc `core.OpenVisibility()`.
      Restricted and empty decisions are built only through
      `core.RestrictedVisibility`, from testkit constants or the test's
      own seeded fixture; the zero `core.Visibility{}` appears only in
      missing-decision tests.
- [ ] **New read paths join the visibility matrix.** A change
      that adds a message read path or an annotate reference form adds
      its rows to `test/acceptance/visibility_matrix_test.go`, on both
      surfaces, for every caller state of the caller roster, through
      the testkit matrix harness
      (`testkit/visibility_matrix_harness.go`) and its runners; see
      [test-writing-contracts.md](test-writing-contracts.md#visibility).
- [ ] **Secrets generated, never shown.** Every
      secret comes from a testkit generator at run time (no constant or
      literal), is never printed or put in a failure message, reaches
      the CLI only through `--principal-env` (`testkit.CallerEnv`), and
      lives in a file from `ServeOptions.Secrets` or
      `testkit.WriteSecretsFile`, never one built by hand; process
      launchers keep the `XDG_CONFIG_HOME` and `RECALL_SECRETS_FILE`
      pins.
- [ ] **Expected corpus IDs derived, not pinned.** Scope:
      eval-corpus fixtures under `test/eval/`, where the corpus named-constant
      rule does not apply. Expected result item IDs are resolved
      from the loaded fixture by a stable human-readable key at setup, not
      hardcoded as raw external IDs (even via constants); the resolver
      fails loudly on zero/multiple matches.
- [ ] **Placed correctly.** Added to an existing file whose scope
      docstring matches, rather than a new near-duplicate file; new files
      open with a scope docstring.
- [ ] **Acceptance tests run in parallel.** Every untagged top-level test
      in `test/acceptance/` calls `t.Parallel()` first, or its doc
      comment states which serial reason applies (`t.Setenv`, a port it
      handed a subprocess that must stay unbound, a tight timing window,
      a closed in-process listener it then dials). The port reason covers
      only what the pick's reservation leaves open: a process that does
      not reserve band ports binding the port by number, or, in the band
      fallback, a `:0` listener or outgoing connection the kernel hands
      it. A port no subprocess binds is no serial reason: it comes from
      `testkit.ReserveClosedPort`; see
      [test-writing-contracts.md](test-writing-contracts.md#parallelism). The `TestMain` cap
      on the default `-parallel` stays in place.
- [ ] **Waits are bounded by wall-clock time.** A wait blocks on a
      signal or polls an observable condition under a `time.Now`
      deadline; no fixed sleep, yield count or retry count stands in for
      it. A window set by the code's own schedule (a logged backoff) is
      counted from the observed event that opens it, and "B follows A" is
      checked by log order, not a latency bound. The explicit
      [startup schema scaling regression](test-writing-guide.md#startup-schema-scaling)
      uses its documented broad comparative performance budget. The explicitly
      user-requested removed-prefix selection regression in
      [test-writing-topics.md](test-writing-topics.md#timing-exceptions-and-measurements) has its separate
      generous CI allowance, measured only around production selection with
      real time and reported on the Task;
      untagged transaction hold times remain observational except for the
      served pass restart's 5-second gross-regression backstop. Require its
      recorded worker work bounds and keep the strict release hold check, per
      [test-writing-topics.md](test-writing-topics.md#store-tests-and-transaction-records). A harness or test that
      builds production code in process, or makes a check of its own,
      replaces the code's own deadline (such as serve's per-probe
      deadline, including the default a zero `Probes.Timeout` selects)
      with a backstop (`testkit.ProbeBackstopTimeout` for probes that
      must answer), under a context bounded no sooner than it. Only a
      test of the deadline itself keeps a short probe deadline, and it
      asserts the timeout result, never up or the bare reason. Whether a
      request waited on a fake's hang is read from its `HangWaits()`, not
      timed. In-process code gets the backstop through a seam that sets
      its `Probes.Timeout`: `cmd/recall`'s `TestMain` sets
      `oneshotProbeTimeout` for every one-shot query, annotate and
      status, and a test that changes it saves and restores it and stays
      serial. In-process code with no seam gets one added, not a re-run
      loop. Only a test of a real serve process meets serve's own
      deadline. Status reports one reason per path by precedence
      (upgrade, database, embedder, chunker), so the test reads status
      again under a wall-clock deadline while any probe shows its timeout
      result (`untilProbesAnswer` in `test/acceptance/`), then accepts
      the reason under test bare or in its `FormatTimeoutReason` form
      (`reasonOrItsTimeout`); see
      [test-writing-guide.md, Core principles](test-writing-guide.md#core-principles).
- [ ] **Parallel subtests create their own deadlines.** A context
      deadline is created where its work runs (right after `t.Parallel()`
      in a parallel subtest), never in a parent and handed to parallel
      subtests, nor used after a `t.Run` whose subtests are parallel. The
      `parallel_deadlines_test.go` scan catches a parallel subtest naming
      an outer context; check by hand a context reached through a closure
      the parent built and one used after a parallel `t.Run`; see
      [test-writing-contracts.md](test-writing-contracts.md#parallelism).
- [ ] **A subprocess's port is banded and its readiness checks
      ownership.** Serve starts through `testkit.StartServe` or
      `startReadyServe`; a test that launches serve itself picks its port
      with `testkit.PickServePort`, and a supervised child's port comes
      from `testkit.PickSupervisorPort`. No port a subprocess binds comes
      from `testkit.PickFreePort` or another bind-`:0`-then-close helper,
      and a port a test dials expecting nothing to answer comes from
      `testkit.ReserveClosedPort` (`closedport.Reserve` in an in-package
      test of a package `testkit` imports), never from such a helper. A
      harness that hands a picked port to a subprocess probes it only
      while the subprocess holds its listener (`testkit.WaitPortOwned`),
      never with a probe that accepts any answer on the port, and judges
      a failed readiness from serve's output (`testkit.ServePortLost`)
      only after stopping it with `SIGTERM` and a bounded wait, never a
      bare kill; see
      [test-writing-contracts.md](test-writing-contracts.md#ports).
- [ ] **Per-attempt effects are counted against attempts that reach
      them.** A supervisor test that asserts a log line, resolver call or
      listing once per launch attempt, or an exact sidecar
      `ConsecutiveFailures`, does not rely on `ConsecutiveFailures`
      alone, which also counts launches refused for a held port. It
      counts the effect itself or subtracts the refusals
      (`waitNotStarted`, `supWaitSidecarFailures`), and an expected
      backoff delay comes from the whole count. Flag an absolute sidecar
      `RestartsLastHour` or first-relaunch delay checked after
      `WaitAllRunning`: a refused first launch makes the next launch a
      counted relaunch and keeps its failure, so both are measured from
      the `WaitAllRunning` record (deltas,
      `supRequireFirstRelaunchLogged`); see
      [test-writing-contracts.md](test-writing-contracts.md#ports).
- [ ] **Hand-built database DSNs set `busy_timeout` first.** Test code
      that opens recall's database without `store.Open` puts the
      `busy_timeout` `_pragma` before every other pragma; see
      [test-writing-contracts.md](test-writing-contracts.md#store-connectors-and-slack).
- [ ] **Files a test runs are written with `testkit.WriteExecutable`.**
      A stand-in binary or script that a test or test helper writes and
      then runs is written with `testkit.WriteExecutable`, never a plain
      `os.WriteFile`, which lets a parallel test's fork make the exec
      fail with ETXTBSY. Code that cannot import `testkit` writes under
      `syscall.ForkLock.RLock` instead (`writeExecutable` in
      `test/eval/harness/wrapper.go`): non-test code a program links (no
      program may link `testkit`), or in-package tests of a package
      `testkit` imports (an import cycle); see
      [test-writing-contracts.md](test-writing-contracts.md#processes-files-and-temp-dirs).
- [ ] **Temp dirs have an owner, and the package links `proctmp`.** Every
      `os.MkdirTemp` has a remover (`t.Cleanup`, `defer`, or `TestMain`
      after `m.Run()`); process-lifetime build artifacts use the testkit
      stable build dir. A new test package whose tests do not import
      `testkit` blank-imports `testkit/proctmp` from an untagged
      `_test.go` file. No non-test package other than `testkit` imports
      `proctmp`, and no program (`package main`) links `testkit` or
      `proctmp`, directly or through another package of the module; a
      non-test helper that only tests import may import `testkit`.
      Anything that must outlive the process lives under
      `proctmp.Base()` or the stable build dir, never `os.TempDir()`; see
      [test-writing-contracts.md](test-writing-contracts.md#processes-files-and-temp-dirs).
- [ ] **Cross-surface changes tested cross-surface.** Behavior touching
      CLI/MCP is exercised through the shared surface runners.
- [ ] **Compared ranked pages come from a settled serve.** A test that
      compares lexical, semantic or hybrid pages read at different
      moments from running serves (transports, surfaces, callers, serves
      in turn) starts serve on `prepareSettledStateDir` or `loadSettled`,
      never `prepareStateDir` or a bare `testkit.Load`: queued work lets
      serve write into `search_fts` between the reads and shift BM25
      scores; see
      [test-writing-guide.md, Core principles](test-writing-guide.md#core-principles).
- [ ] **Topic tests follow [test-writing-topics.md](test-writing-topics.md).** A Topic test runs both
      surfaces through `testkit.RunTopic` and compares them with
      `testkit.CheckTopicEquivalence`; builds argv and tool names from
      `TopicOperations` and `TopicParamSpellings`; follows the
      byte-preserving MCP runners
      ([test-writing-topics.md, Surfaces and runners](test-writing-topics.md#surfaces-and-runners)),
      roster sampling and usage observers
      ([test-writing-topics.md, Deployments, roster and matrix](test-writing-topics.md#deployments-roster-and-matrix)),
      and complete bulk snapshots with operation-specific pagination
      fixtures (the paged-read rule in Surfaces and runners, and
      [test-writing-topics.md, Staged writes, input limits and merges](test-writing-topics.md#staged-writes-input-limits-and-merges)); holds no key, alias,
      value, owner, size or limit literal and no inline YAML or JSON
      outside `testkit/`; waits on an observable state, never a fixed
      sleep; starts its availability fixture from
      `testkit.StartStatusDeployment` (never `testkit.Load`, which is open
      mode) and seeds an upgrade after serve started; keeps
      `human_callers` fixed in a visibility-settings test; and adds each
      new Topic operation or search mode to the shared tables (identity matrix, parity,
      error tiers, rejection redaction, the never-exposed sweep, the query-log
      table in `topics_logging_test.go`, the
      `mcp.Tools()` loops). Alias add and alias remove also join the caps,
      bulk, admin, keys-and-values, pagination and isolation tables; their
      runner rows (`TopicOpAliasAdd`, `TopicOpAliasRemove`) use `Aliases` and
      `AliasInput`, and decode into `AliasAdd` and `AliasRemove`. Coverage
      for `TopicOpMerge` uses `IntoKey` and `FromKey`, decodes into `Merge`,
      and joins the same shared tables. Its CE-18 bound inputs come from
      `TopicMergeBoundScenario` and `SeedTopicMergeBoundState` in
      `testkit/topic_merge_fixture.go`, including each lowered cap.
      Exact write schemas and ordered duplicate states use shared key sets and
      state-only builders from [testkit](../../testkit/doc.go); no historical
      fields or mutation counts remain. Verify CLI text/JSON, HTTP MCP and stdio
      MCP text/structured equality, missing-target aliases and last-value or
      addressing-alias removal. Require independent durable key/value/usage
      observations before repeats, unchanged-repeat effects, current-key
      reassertion/reassignment and merge confirmation through retained deferred,
      retired inline and cleaned deferred sources. Concurrent results and final
      state must match a valid serial order with owner/admin checks preserved.
      Six-write retry cases reuse the shared fixture and owned phase controls,
      bridge/proxy/serve launchers, hermetic environments, registered teardown and
      bounded observable waits. Actual `visible_commit` acknowledgements plus
      independent snapshots establish pre-commit death or post-commit lost reply;
      transport loss or no-op `state_confirmation` alone cannot. Check exactly
      two unchanged upstream payloads/declarations for one retry, exhaustion
      without a third attempt, and one attempt on cancellation or ordinary
      refusal. Keep all six request-end cancellation rows and reads outside
      the write set. Never enable commit holds during performance measurement.
      Query-log checks use `QueryLogEntry.Operation` and `TopicParamsJSON`
      (both SQL NULL for message rows), `DecodeTopicLogParams` for presence,
      `CountTopicQueryLog` / `CountTopicQueryLogStateDir` for whole-table
      companion counts, and `BreakTopicQueryLog` / `RestoreTopicQueryLog`
      for real write failures. `testkit/querylog.go` holds the
      expected-JSON, TEXT-storage, foreign-key and marker helpers
      ([test-writing-topics.md](test-writing-topics.md#surfaces-and-runners));
      check atomic row pairs, privacy-safe diagnostics and unchanged outcomes.
      A paged-read test builds paging parameters with
      `TopicKArg`, `TopicMaxTotalArg` and `TopicCursorArg`, follows a chain
      through `MatrixDeployment.TopicPages` or `TopicChainItems` and seeds its
      population from `testkit/topic_read_fixture.go`, never a loop, count or
      cursor of its own. A store test seeds through the `TestOnly`
      entry points (test-only, no production caller), takes placeholders
      from the `TopicStore*` fixtures, and gives each new Topic statement a
      plan case in `internal/store/schema_plan_test.go` that references the
      production SQL constant, not a copy. A Topic store test installs
      `testkit.RecordTopicTx` on its store (it fails the test on any
      violation of the limit checks `topicTxLimitChecks` lists in
      `testkit/topic_txlog.go`). Check that the UPDATE/DELETE pair exception is
      limited to qualified `MergeWork` batches
      ([topics-remove-cleanup.md, The purge primitive](../architecture/topics-remove-cleanup.md#the-purge-primitive)).
      Selection/order, conditional outcomes, replacement and durable retry
      tests belong in the store tests; worker-loop tests belong in
      `internal/worker`. Key-version guards use `TestOnlySeedTopicKeyVersion`
      without a real key change. Check the
      [background read-only checks exception](../architecture/topics-bounds.md#owner-scoped-background-read-only-checks)
      through exact raw-entry counts, owner qualification, snapshot retention
      while a writer commits, held-lease progress and strict read-only records.
      Ordinary/backlog selection and phase-end checking share one exception:
      each owner visits at most its stored rows with bounded memory. Only
      `worker_selection_read` and `phase_check_read` with every read-only fact
      intact escape the ordinary raw-entry ceiling; run negative record cases
      against both kinds and keep every write check strict. Preserve the
      cap-prefix selection and blocker-at-1,001 phase-check regressions under
      the explicit timing allowance ([test-writing-topics.md](test-writing-topics.md#timing-exceptions-and-measurements)), with
      exact counts, both phase blockers and the all-removed case. Measured
      elapsed times belong only in the Task.
      Worker cases use `TopicWorkerBounds`, `TopicWorkerFailureValues` and
      the named over-limit fixtures; gate records run the five fairness checks
      in `GateTopicChecks` plus an explicit `CheckGate` call with
      `GateTopicInputViolations` to check the input cap. Retain Topic progress
      and message wait-bound assertions together, including actual concurrent
      no-op item producers opening no stretches and gate completion before
      probes/writes on normal, cancelled and panicking exits. Served tests
      wait on status, the gate record or
      `WaitTopicEmbeddingCounts`/`WaitTopicEmbedded` and
      assert drained outcomes. The drain wait covers pending and failed,
      while key-change completion uses `WaitTopicAwaitingDrained` for the intended
      caller's public `awaiting_reembed`, and `WaitTopicReembedded` uses exact
      public phase counts as described
      in [test-writing-topics.md](test-writing-topics.md#waits-holds-and-clocks). Check whole served
      phase coverage and its short-timer failed-retry case
      there; phase status partitions belong in store tests, audience and
      mapping in core. Retry due times use the store clock; outage re-probe
      delays use the worker clock in process. Timing overrides require
      explicit child opt-in and matching record checks; release, fairness
      and CLI contention measurements keep production spacing. No worker-pause
      seam; hold pending with CLI before serve, fake TEI outage or the fake's
      existing pause seam (`NewTopicEmbedPause` owns its files and release),
      and show failure through the refusal marker. Check the
      key-change fixture and score-twin catalogue ([test-writing-topics.md](test-writing-topics.md#embedding-models-and-passes)):
      successive aliases, the refusal-marked alias and derived multi-batch
      population are shared, final-key scores match a fresh admin-created
      owner through both search surfaces with the deterministic fake, and
      failed re-embedding retry success is proved on in-process clocks. No
      fixed sleep replaces an awaiting drain. Message-separation checks
      wait for worker vectors; isolation waits before each semantic/hybrid read.
      Phase unit tests use `TopicEmbed.Round`/`Check` and fake clocks, never a
      real 10-second wait. Distinguish checker, poll and backoff sleepers and
      verify checks continue during blocked admission/embed/probe and outages,
      then stop before store close. Guard tests separate the store check and
      end write with a superseding transition between them. The state-only
      end preserves all other fields, takes no lease and has its own spaced
      `phase_end` write record. Failed-value cases use
      `UpgradeFakeInputFailure` and real worker outcomes; cancellation and
      reverted-resume paths never expect a Topic phase.
      Release Topic tests use `ReleaseHarnessOptions` configuration fixtures
      and the shared release helpers ([test-writing-topics.md](test-writing-topics.md#release-topic-tests)), with
      `BeforeStart` seeding only test-owned state. A retained `StateDir` keeps
      its caller's cleanup owner and existing configuration; restart never
      repeats the hook. Freshness measures the
      owner's own Topic from add return through the target hit and zero
      `not_yet_searchable`, then compares settled CLI/MCP pages. Check idle and
      backfill gate windows, the seven-owner population ceiling and display-key
      target-before-control ranking. Review the alias/merge fixture and strict
      ordering, count-and-byte-bounded stopped-serve awaiting seed, same-state restart
      and key-change timing against the release Topic conventions ([test-writing-topics.md](test-writing-topics.md#release-topic-tests)).
      Check each measured interval for actual message activity, qualified
      semantic/hybrid completions in the freshness and shared windows, and
      unqualified terminal straddlers. Require a separate fresh Topic for
      parity, error-returning background probes with cancellation/join, and
      complete gate/transaction correlation through the final worker batch and
      joined quiescence. Keep drain-boundary requests whole and the input,
      fairness and duration checks together. Preserve the upgrade workload and
      after-phase alias ranking; escalate ranking failures with scores and
      positions, never weaken fixtures. Transaction limits and spacing remain
      strict; freshness tests record write-lock hold without asserting a
      per-transaction bound. Real-backend evidence
      requires an authorized release run: compilation/vetting alone proves no
      freshness or ranking result. Measurements belong only in the external run record.
      Operation timing uses the shared full-workload performance dataset and
      constants, restores full live state while cleanup is held, and restores
      every destructive sample outside timing. All six mutation classes require
      exact independent before/after keys, values and usage outside the timed
      RPC, rejecting no-ops even when a state-only result is correct. Attribute only complete
      foreground transaction spans inside the reused-session RPC interval
      after joined shutdown; assert per-operation p95 holds, give reads no
      hold samples, and log the absolute transaction ceiling only. Follow the
      performance dataset conventions ([test-writing-topics.md](test-writing-topics.md#release-topic-tests)).
      Write-lock timing uses the shared full-scale write-lock fixtures and independent
      probe, asserts layout and work premises, and joins all work before full
      record checks. Check the release hold ceiling separately from the
      probe's whole-call wait upper bound, which has no ceiling. Require
      successful message/probe calls and exact query-log counts, incremental
      live progress reads, separate restarted gate logs for zero-input proofs,
      and final partition bounds against the same linked conventions.
      Check the fixture deadline against the full pass batch calculation and
      phase allowances, and the outer release deadline against the fixture
      plus remaining gate work with margin. Concurrent message queries keep
      independent per-call deadlines; stopping the loop joins its in-flight
      call before closing the session. Fixture cancellation must not become a
      query failure, and genuine query, timeout and close errors must remain
      failures. Require hermetic regressions for that lifecycle.
      Merge tests use the named counts and collapse builder
      ([test-writing-topics.md, Staged writes, input limits and merges](test-writing-topics.md#staged-writes-input-limits-and-merges));
      cases above the shared source-plus-probe read bound assert the
      staging signal, and valid deferred fixtures compare reads before and
      after completion while preserving active marks and stage/lease state.
      Foreground completion moves live marked rows intact; clean-up leaves
      staging-stage values in place and protects anomalously finished leased
      stages. Both modes and their interleaving need coverage.
      Acceptance compares whole get/list/usage/status reads and lexical match
      sets while clean-up is held with the same reads after clean-up, using
      `TopicCleanupHoldFile`, `ReleaseTopicCleanupHold` and
      `WaitTopicCleanupDone`. Concurrent merge results and final state must
      match one serial order against each mutation family; after clean-up,
      `CheckTopicConsistency` proves usage equals stored data and no orphan
      rows remain. Follow the named cases and helpers in
      [test-writing-topics.md, Staged writes, input limits and merges](test-writing-topics.md#staged-writes-input-limits-and-merges).
      Purge regressions use the linked SQLite runtime and production SQL to
      prove live-source growth does not increase scan work, charge protected
      and duplicate candidates within the read bound, and show rechecked seeds
      make progress through a protected prefix. Plan checks require a bounded
      coroutine stream for purge; mark and stage-reference clearing may use a
      flattened `UNION ALL` stream, still bounded before filtering and without
      materialization or sorting. Their production-SQL tests charge all raw
      candidates and check stale seeds and protected-prefix progress. Checks
      still reject table scans when aliases collide
      (see the purge and plan rules in
      [test-writing-topics.md, Store tests and transaction records](test-writing-topics.md#store-tests-and-transaction-records)).
      A batch-spacing test steps a fake `Clock` and the store's sleep
      seam instead of sleeping. A lease-expiry test steps the fake `Clock`
      in process, or sets `RECALL_TOPIC_LEASE_TTL_MS` in a launched process
      (`testkit.TopicStoreShortLeasePeriod`), never a fixed sleep, and
      reads stage and lease state through `testkit/topic_state.go`
      (`TopicStagedWrite`, `TopicLeaseUnexpired`, `TopicStageStates`), never
      raw SQL, except in `internal/store`'s own tests, which query the stage
      and owner tables directly. An acceptance test of an add takes its
      inputs from `testkit/topic_accept_values.go`, `topic_parity_add.go` and
      `topic_bulk.go`, with sizes computed from core's constants. Public
      500/501 cases count duplicates, no-ops and missing targets, combine CLI
      inputs and validate every item beyond either bound. Byte overflow wins
      before count, then item-size/embedding checks. Successful bulk setup
      uses `TopicValueBatches` or established store seeds, preserving full
      populations; oversized originals verify atomic refusal. A permitted
      staged mutation uses `SeedTopicReadBoundSplit` with explicit present
      and absent requested values and checks its returned complete seed. A
      staged add held across processes uses `StartTopicCLI`, `StartTopicMCPCall`,
      `DialTopicDroppable` and `WaitTopicStageAbandoned`, never a fixed
      sleep; and a launched Topic process records `RECALL_TOPIC_TX_LOG`
      through `testkit/topic_launch.go` (holds are recorded; the served pass
      restart also checks worker work and a gross hold backstop, described in
      [test-writing-topics.md, Store tests and transaction records](test-writing-topics.md#store-tests-and-transaction-records)).
      A search test takes its query words, seeds, tie sets and sizes
      from the search fixtures in `testkit/topics_fixture.go`, and a test that
      compares lexical scores first waits for the owner's staged writes and
      clean-up to finish. Semantic tests seed through `SeedTopicVectors` or
      `SeedTopicVectorsStateDir`, using the single production embedding-text
      builder and shared live placement; they never hand-write model state.
      Model lifecycle tests reach state through production transitions and
      use `TestOnlySeedTopicEmbeddingState` only for starting records those
      paths cannot produce (pass progress or an earlier model off the list);
      snapshots and bounded waits use the shared state helpers.
      Pass completion uses `WaitTopicPassesDone` (both list empty and note
      clear) with its three-minute backstop; generic waits remain at 30 seconds.
      Timeout diagnostics show numeric cursor history and elapsed time. A
      served kill confirms an unfinished committed prefix and never retries
      with a larger fixture; restart logs show actual deletion counts and rate.
      Model/vector boundary/count helpers and store KNN form assertions follow
      [test-writing-topics.md](test-writing-topics.md#embedding-models-and-passes). Deferred-purge checks
      compare persisted and recomputed counts without repair; outage rows
      extend `topics_embedding_test.go` on both surfaces and retain the real
      no-resolved-embedder startup case. An alias add or remove test takes its keys, bulk
      sets, bound scenario, call-limit lists and CE-23 pairs from
      `testkit/topic_alias_fixture.go` (`TopicAliasKeys`, `TopicAliasKeysOfSize`,
      `TopicAliasBoundScenario`, `TopicAliasCallLimitCases`, `TopicAliasPairs`),
      and extends the isolation alias scripts
      (`TopicIsolationBotACoreAliasScript`, `TopicIsolationBotBAliasScript`)
      rather than copying them. A staged alias add uses
      `SeedTopicAliasReadBound` / `TopicAliasReadBound` with a permitted list,
      and compares its whole result to the same inline call. Internal store
      thresholds are not public acceptance limits. Chunked setup never
      replaces visibility, cancellation, renewal, abandonment, expiry,
      resident sweep, killed-CLI or recovery proofs. Full release populations,
      maximum-key bounded setup/removal, the 256 × 4 KiB add and large exempt
      merge/delete remain intact; oversized original release calls are
      count-limit refusals, with no lease or mutation. See [test-writing-topics.md](test-writing-topics.md#staged-writes-input-limits-and-merges).

## Red flags

- A new test file duplicating the scope of an existing one.
- Copy-pasted multi-line setup blocks across tests.
- Assertions on exact error-message text (assert type/sentinel or a
  stable substring instead). The exception is a Topic catalogue text:
  it is asserted byte for byte through core's constants (never a retyped
  string), because both surfaces must return the same bytes and the parity
  checks compare them.
- `t.Skip` without a linked issue.
- Tests that pass with the code change reverted (test the fix, not the
  scaffolding).
