# Test writing: repo-specific contracts

The contracts every test in this repo follows, beside the
[test writing guide](test-writing-guide.md), which is the entry point. The
harness and fixture inventory is the `testkit` package comment
([testkit/doc.go](../../testkit/doc.go)) and each fixture file's header.
Topic tests also follow [test-writing-topics.md](test-writing-topics.md).

## Fixtures and literals

- **No fixture literals outside testkit.** Scope: the testkit acceptance
  corpus (`testkit/testdata/corpus/`) and the JSONL connector fixtures
  (`testkit/testdata/jsonl/`), enforced by `testkit/lint_test.go`. Never
  embed a corpus channel name, author, external ID, timestamp or
  distinctive text fragment, or a JSONL fixture poster, conversation or
  message ID, name or conversation token, as a literal in a test file
  outside `testkit/`. Use (or add) a named constant exported by `testkit`.
  A new fixture family registers its distinctive literals in the
  meta-test's deny-set (`buildDenySet`). Fixture constant identifiers name
  a role, never a person's name, because the lint matches identifiers too.
- **Name lookup uses the name-lookup fixture.** Every test of name matching
  or name lookup takes its posters, names, IDs and queries from
  `testkit/name_lookup_fixture.go`: pure matcher tests use a set's
  `MatcherPosters`, store-backed tests `LoadNameLookupSet`, serve and
  surface tests `PrepareNameLookupState`. Short query fragments are not in
  the deny-set, but tests still use them only through the constants. The
  matcher's rules are in [name-matching.md](../architecture/name-matching.md).
- **The query poster filter uses the poster-filter fixture.** Every test of
  `--poster` / `poster` and `matched_posters` takes its posters,
  conversations, messages, rename scripts and expected outcomes from
  `testkit/poster_filter_fixture.go`, loading it with `LoadPosterFilter` in
  process or `PreparePosterFilterState` for serve. Put the value on
  `SurfaceRequest.Poster` (nil means unused; a non-nil empty value reaches
  each surface's validation). `CheckEquivalence` compares `matched_posters`
  and each envelope's `posters`, where an absent field differs from an empty
  list and a null from `[]`. A demo transcript renders the command a user
  would type with `testkit.CLIQueryCommandLine`.
- **Query bind-limit tests share `testkit/queryseed`.** Its
  [bulk seeder](../../testkit/queryseed/seed.go) supplies items, FTS rows,
  annotations and optional paired chunks without importing store or core.
  Use its constants and `VariableLimit` for boundary populations.
- **Shared fixtures are read-only for consumers.** A new case is added to the
  fixture, with its hand-derived outcome and its literals registered in the
  deny-set, never built in a test.
- **No inline YAML, JSON or JSONL in test files.** Scope: config files and
  JSONL connector sources. Build JSONL records as `testkit.JSONLRecord`
  values from constants and render them with the testkit renderers; a JSONL
  fixture file changes together with its spec in
  `testkit/jsonl_fixtures.go`, or the two-way drift check fails. Build
  `connectors.yaml`, `visibility.yaml` and `topics.yaml` with the
  `testkit.Connectors*`, `testkit.Visibility*` (and the cross-file
  `testkit.ConfigPair*`) and `testkit.TopicsConfig*` fixture families, and
  pass them through `ServeOptions`, `testkit.Load`'s `Options` or
  `MatrixOptions`; a nil `TopicsConfig` leaves the state directory's
  `topics.yaml` untouched. Each family is described in
  [testkit/doc.go](../../testkit/doc.go). Review enforces this rule; no lint
  does.
- **Derive expected corpus IDs from the loaded fixture, never pin them.**
  Scope: eval-corpus fixtures under `test/eval/`, where the named-constant
  rule does not apply. Resolve each expected ID from the same loaded
  manifest and corpus the code uses, by a stable human-readable key (author,
  channel, a text substring) at test setup. Never hardcode a raw external ID
  (a Slack `ts`), even as a constant. The resolver fails loudly
  (`t.Fatalf`) on zero or several matches.
- **File-scope docstring.** Every test file opens with a comment stating its
  scope: what it covers and, where relevant, what it does not. Read it
  before adding a test; add to an existing file whose scope matches before
  creating a new one.
- **Fixtures and helpers go in `testkit/`,** not copy-pasted setup blocks.
  If two test files need the same setup, promote it to a testkit helper.

## Visibility

The rules the tests check are in
[read-path-visibility.md](../architecture/read-path-visibility.md).

- **Core reads pass `testkit.OpenVisibility`.** An in-process call to a
  core API taking a [visibility decision](../architecture/read-path-visibility.md#2-fail-closed),
  when open access is intended, passes
  `testkit.OpenVisibility`, never its own `core.OpenVisibility()`.
  Restricted and empty decisions are built only through
  `core.RestrictedVisibility`, with conversation keys from testkit
  constants or the test's own seeded fixture. The zero `core.Visibility{}`
  appears only in tests of the missing-decision failure. Store tests of the
  restriction use `store.Unrestricted` and `store.RestrictToConversations`.
- **Caller-derived decisions come from the gate and the caller roster.** A
  test of what a declared caller sees passes `core.GatedVisibility` on a
  resolved deployment, never a `RestrictedVisibility` it built for the
  caller, and injects freshness time through `core.Deployment.Clock`, never
  wall time. Caller states and their expectations come from the caller
  roster (`testkit/caller_roster.go`), computed from fixture constants;
  data only admin may see comes from the admin-only populations
  (`testkit/jsonl_admin_only.go`).
- **Every visibility-sensitive read path joins the matrix.** A change that
  adds a message read path (a mode, a leg, a count, a cursor form), an
  annotate reference form, or any read whose answer depends on the caller's
  visible set (membership, caller-scoped status, a poster filter) adds its
  rows to `test/acceptance/visibility_matrix_test.go`, on both surfaces, for
  every caller state of the roster, on the matrix harness
  (`testkit/visibility_matrix_harness.go`). Annotate is admin only, so its
  rows expect every other state to get `core.RefusalAdminCallerRequired`.
  Each leg covers a zero-visible caller (an accepted caller with an empty
  visible set gets empty results, never everything) and, where the path
  names a conversation or item, compares an invisible target's output with
  a nonexistent one's byte for byte (apart from `request_id`) on both
  surfaces. Membership expectations come from
  `testkit/membership_expectations.go`, never hand-written lists.

## Secrets are generated at run time and never shown

- Every admin secret comes from the generators in `testkit/secrets.go`.
  Never write a secret as a constant or literal, and never print one: not
  in `t.Log`, a failure message or a subtest name. A `testkit.TestSecret`
  renders as a fixed marker; call `Reveal` only to hand the value to the
  code under test or compare bytes. Check output with
  `testkit.AssertNoSecrets`, which reports a location and count, never the
  value.
- A secrets file comes from `ServeOptions.Secrets` or
  `testkit.WriteSecretsFile`, never built by hand. Both write mode 0600 in a
  test-owned directory outside the state directory.
- The admin secret reaches the CLI only through `--principal-env`
  (`testkit.CallerEnv`). `testkit.CallerLiteral` is for non-secret values
  only (placeholder poster IDs, a `NewWrongSecret` value).
- **Every helper that launches a recall process keeps the isolation pins:**
  `XDG_CONFIG_HOME` on a test-owned directory and `RECALL_SECRETS_FILE` set
  (empty, or the test's own file), so no child reads the developer's real
  secrets; `XDG_DATA_HOME` on a test-owned directory with
  `RECALL_STATE_DIR` stripped, so a child that resolves the default state
  directory (any invocation without `--state-dir`, a rejected one included)
  never reaches the developer's real one; and both sidecar endpoints on
  `testkit.ClosedSidecarEndpoint`
  ([test-writing-guide.md, Where tests live](test-writing-guide.md#where-tests-live)).
  `testkit.HermeticRecallEnv` sets all six; pass the harness's environment
  on (`ServeHarness.Env`, `WrittenSecrets.Env`, `WrittenSecrets.Setenv` in
  process) rather than building a new one. A test that wants an
  environment-resolved state directory sets `RECALL_STATE_DIR` to its own
  temp dir explicitly.

## Store, connectors and Slack

- **Topic store queries assert their plans; pinned migrations stay
  frozen.** A store query on a Topic access path asserts its plan with
  `assertTopicPlan` in `internal/store/schema_plan_test.go` and adds or
  matches a case in `TestTopicPlan_AccessPaths`, whose case table is the
  access-path table. Never edit migrations 015 or 016 (their digests are
  pinned); a missing index takes a new forward migration with the next free
  number, documented as a schema exception.
- **A database opened by hand sets `busy_timeout` first.** Test code that
  opens recall's database with its own DSN rather than `store.Open` adds
  `busy_timeout` as its first `_pragma`. Pragmas run in DSN order on every
  new connection, and one that reads before `busy_timeout` is set fails at
  once on a lock instead of waiting.
- **Connector logic is tested in process on the test clock.** Load state
  with `testkit.Load` and `Options.JSONL`, drive `Handle.JSONL`, and move
  time only through the harness's `testkit.TestClock`, never a
  `recall serve` process or the wall clock. Contract and runner tests use
  `testkit.FakeConnector` and `testkit.ConnectorRig` and the fake's scripted
  call hooks. Purge tests explicitly opt in with
  `testkit.NewFakeExhaustiveConnector`, or
  `testkit.NewFakeExhaustiveReauthConnector` for auth recovery, and script
  listing answers with `WithFakeExhaustiveListing` or `SetExhaustiveListing`.
  A false answer keeps a pending purge pending; ordinary fake construction
  never implements `ExhaustiveLister`, even with the answer option. See
  [`testkit/doc.go`](../../testkit/doc.go) for the canonical option inventory;
  use the same rig, call hooks and injected clock.
  The exception is an acceptance test of serve's connector wiring
  (scheduler, config refusals, status): it runs real serve through
  `testkit.StartServe` with a short `cycle_interval` and waits by bounded
  polling on observable state.
- **Slack connector tests use the fake Slack Web API.** Every Slack
  connector test, in process or served, talks to `testkit/fakeslack`, never
  real Slack or the network, and is set up through the Slack harness
  (`testkit.Load` with `Options.Slack`, or `testkit.StartSlackServe`), not
  by wiring the fake, secrets file and connector by hand. The
  [fake's package comment](../../testkit/fakeslack/doc.go) describes scenarios,
  controls and fault injection; [testkit's inventory](../../testkit/doc.go)
  covers the harness APIs.

  - Extend the harness with additive options and the fake with variant
    scenarios built from `fakeslack.DefaultScenario()`, never a second
    harness or fake. The default scenario gains only what no existing
    assertion enumerates.
  - Set ordered `SlackReaderOptions` in `SlackOptions.Readers` or
    `SlackServeOptions.Readers`; each key defaults to a generated bot token.
    Use `Instances` with `SlackInstanceOptions` for several instances;
    `SlackTwoWorkspaceInstances()` pairs with `fakeslack.BotScenario()` for
    two teams. For channel/history variants, compose the completed scenario
    with `fakeslack.WithChannelReaders` and use `SlackChannelReaders()` for
    two distinct bots joined to both channels.
  - Build configuration with `ConnectorsSlack`/`SlackReaders` or
    `ConnectorsSlackInstances`, and refusal cases with
    `ConnectorsInvalidSlackReaders`/`ConnectorsInvalidSlackRemovedKey`,
    following the [configuration fixture rules](#fixtures-and-literals).
    Change a key's file value with `RotateReaderToken`; fake acceptance is
    separate. Use `RestartWithInstance` with `SlackReaders` to change Reader
    configuration, or served `RestartInstance` to select an instance;
    peer configurations are preserved.
  - The fake's IDs, names and texts are in the deny-set; tests name them
    only through its constants. Successful tokens use `NewSlackBotToken`;
    negative cases use `NewSlackWrongShapeToken`. Follow the
    [secrets rules](#secrets-are-generated-at-run-time-and-never-shown): token
    values and substrings stay out of literals, examples, logs, fake responses,
    assertion diagnostics and subtest names. Recall's per-Reader counts use
    Reader Keys; fake per-token observations use safe names, never token text.
  - Connector code always sends explicit bounds and never depends on the
    page order of history or replies, and classifies a conversation by the
    flags in complete `users.conversations` listings, never its ID prefix;
    the fake's order and IDs are chosen to catch code that does.
  - A served test reaches the fake only through
    `ServeOptions.ConnectorBaseURL`; `HermeticRecallEnv` strips
    `RECALL_CONNECTOR_BASE_URL` from every other serve.
  - The in-process `TestClock` holds still on observation. It advances only
    through explicit test actions or client sleeps: creation and handoff
    waits, cap waits and `Retry-After` holds. Add no silent preparation padding.
    Served Slack harnesses shorten only client creation, as
    [The Slack harness](../../testkit/doc.go) describes; tests proving the
    production creation wait keep it. Handoff waits, method caps,
    `Retry-After` holds and shared authentication remain enabled.
    All Readers across instances and same-process `Rebuild` calls share one
    `auth.test` window; `Restart` creates a new process window. A backfill
    spread over several cycles sets `SlackOptions.RequestClockStep` so the
    budget bites, rather than a hand-written clock-advancing `Transport`.
  - The trailing rescan runs by default, as in serve; a test that pins the
    per-cycle path alone sets `SlackOptions.NoRescan`. An in-window rescan
    case also runs with `NoRescan` and asserts nothing reflected, so it
    fails without the rescan.
  - DM tests use `SlackDMListFake` (`fakeslack.DMListScenario`) with
    `SlackDMRosterReaders`, `SlackDMVisibility` and `SlackDMRoster`. Reuse the
    [existing per-path runners](../../test/acceptance/slack_dm_test.go) for
    Reader/person, Reader/Reader and group DMs; derive expectations from
    fixture memberships, the gate and roster. A "never looked up" assertion
    reads the fake's `users.info` record next to a premise that some lookup
    did happen.
  - Fail a Reader with named fake faults or `RevokeNamedToken`; heal it with
    fault clearing or `AcceptBotToken` plus `RotateReaderToken`, advancing
    through the auth retry interval. `RemoveReaderToken` removes a file
    entry; configured removal uses `RestartWithInstance`/`SlackReaders`.
    Drive joined memberships and freshness with the injected clock, checking
    that a healthy peer keeps shared DMs fresh. Start at
    `SlackPrepareClock(span)`; all explicit advances and client sleeps,
    including startup/restart and handoff waits, must fit within span.
    A test that then waits for a served cycle leaves one extra cycle step,
    because cycle times are stored to the second. Never wait on wall time
    for membership expiry.

## Processes, files and temp dirs

- **Temp dirs must not leak.** Every `os.MkdirTemp` has an owner that
  removes it (`t.Cleanup`, a package `TestMain` after `m.Run()`, or
  `defer`). Process-lifetime build artifacts use the stable-build-dir
  helpers (`testkit.StableBuildDir`, `testkit.EnsureProcessArtifact`, or the
  lock-free content-addressed variant for artifacts built from constant
  in-repo source); never share one copy across processes behind a lock held
  for the process's life. The stable dir's cache base is fixed at package
  init, so swapping `$HOME` or `$XDG_CACHE_HOME` does not redirect it.
  - An owner does not run when the process is killed or a `go test
    -timeout` panic ends it, so every test process runs in a private temp
    dir from `testkit/proctmp` that the next test process reaps. A package
    whose tests do not import `testkit` adds
    `_ "github.com/gabemahoney/recall/testkit/proctmp"` to one `_test.go`
    file with no `//go:build` line. No program (`package main`) links
    `testkit` or `proctmp`, directly or through another package;
    `testkit/proctmp_coverage_test.go` enforces both.
  - Anything that must outlive the process goes under `proctmp.Base()`,
    never `os.TempDir()`. A test that binds a unix socket keeps its dir's
    path short (`prepareShortStateDir`).
  - The reasons and the rest of the rules (eval-output retention, `/tmp`
    scratch, never sweeping `$TMPDIR/recall-tmp`, the disk pre-flight) are
    in
    [engineering-best-practices.md, Test artifact & disk hygiene](../architecture/engineering-best-practices.md#test-artifact--disk-hygiene).
- **A spawned long-lived process dies with the test process.** A helper that
  starts `recall serve`, a `recall mcp-stdio` bridge (which exits only when
  its stdin closes) or another process meant to outlive one call sets
  `SysProcAttr.Pdeathsig` to `SIGKILL`, because a `go test` timeout exits
  without running `t.Cleanup`.
- **Recall children share a private SQLite compilation cache per test process.**
  Testkit fixes its path at package initialization under `proctmp.Dir()`,
  independent of later `HOME` or `TMPDIR` changes. It outlives individual
  tests and is reaped with the process's temp directory, including after an
  abnormal exit. The ordinary and supervisor-hook binary builders share one
  bounded, hermetic `status --json` warm-up before returning; its scratch
  state is removed immediately. `HermeticRecallEnv` strips any inherited
  `RECALL_SQLITE_COMPILE_CACHE_DIR` and pins the process-owned path without
  changing the parent's environment. The supervisor and install harnesses
  also pin it in their environments built from scratch. Reuse these builders
  and environments; do not give the cache an individual test's lifetime.
  The seam's defaults, trust requirement and fallback are in
  [serve.md, SQLite compilation cache](../operator/serve.md#sqlite-compilation-cache).
- **A file a test writes and then executes is written with
  `testkit.WriteExecutable`,** never a plain `os.WriteFile`: a process a
  parallel test forks while the write descriptor is open keeps it until it
  execs, and exec of a file still open for writing fails with ETXTBSY
  (golang/go#22315). Code that cannot import `testkit` (non-test code a
  program links, or in-package tests of a package `testkit` imports) holds
  `syscall.ForkLock.RLock` around its own write (`writeExecutable` in
  `test/eval/harness/wrapper.go`). Retrying an exec on ETXTBSY is a
  fallback, never the fix.

## Ports

- **A subprocess's port comes from its band, and the subprocess is ready
  only once it holds the port.** Start serve through `testkit.StartServe`
  (or `startReadyServe`), which picks the port, waits for serve to own it
  and relaunches on a fresh port if serve loses it. A test that launches
  serve itself picks with `testkit.PickServePort`; a supervised child's port
  comes from `testkit.PickSupervisorPort` or
  `testkit.WithSupervisorFreePorts`. Never use `testkit.PickFreePort` or any
  bind-`:0`-then-close helper for a port a subprocess will bind: an
  ephemeral-range port can go to any `:0` listener or outgoing connection
  first. The pickers draw from bands below that range and reserve each pick
  for the life of the test process; a pick whose reservation fails names the
  cause. The headers of `testkit/port_bands.go` and
  `testkit/port_ownership.go` explain the bands, the fallback and the race.
- **Transient listener probes exclude forks until Close.** In a process
  that forks, hold `syscall.ForkLock.RLock` from before Listen through Close
  (`portBindable` in `testkit/port_bands.go`): close-on-exec still lets a
  forked child hold the socket before exec. Apply this guard only to short
  probes.
- **Readiness checks ownership.** A harness probes the port only while the
  subprocess holds its listener there (`testkit.WaitPortOwned`), never with
  a probe that accepts any answer. It stops a serve whose readiness failed
  with `SIGTERM` and a bounded wait, never a bare kill, and only then judges
  from its output whether the port was lost (`testkit.ServePortLost`). The
  supervisor applies the same rule to its children
  ([supervisor.md, Readiness and port ownership](../architecture/supervisor.md#5-readiness-and-port-ownership)).
- **A port nothing must answer on comes from `testkit.ReserveClosedPort`**
  (`closedport.Reserve` from `testkit/closedport` where `testkit` cannot be
  imported), never a bind-`:0`-then-close helper. It holds a socket bound on
  `127.0.0.1` without listening until the test ends, so every dial is
  refused and no bind on `127.0.0.1` or a wildcard address can take it.
  Reserve it before starting anything that dials it. `PickFreePort` is only
  for a port number nothing binds or dials. A test that needs a port
  occupied binds `127.0.0.1:0` itself and holds the listener.
- **A supervisor test counts only the launch attempts that reached the step
  it checks.** A sidecar's `ConsecutiveFailures` also counts a launch held
  back because another process holds its port, which ends before device
  placement
  ([supervisor.md, Sidecar children](../architecture/supervisor.md#16-sidecar-children)),
  and any supervisor test can meet such a refusal. So a test that asserts a
  per-attempt effect n times waits on the effect's own count
  (`SupervisorHarness.WaitNvidiaSMICalls`), or on `ConsecutiveFailures`
  less the refusals the supervisor log records (`waitNotStarted`,
  `supWaitSidecarFailures`, both counting with `supPortRefusals` and never
  accepting a `port_conflict` record whose refusal may not be logged yet).
  The expected backoff delay is `DefaultRestartPolicy.Delay` of the whole
  `ConsecutiveFailures`. A refused first launch makes the next launch a
  counted relaunch whose failure stays counted after the sidecar is ready
  ([supervisor.md, Restart policy and child states](../architecture/supervisor.md#6-restart-policy-and-child-states)),
  so `RestartsLastHour` and the first relaunch's delay are measured from
  the `WaitAllRunning` record (deltas, `supRequireFirstRelaunchLogged`),
  never from zero. To have launches refused, hold the port: bind
  `127.0.0.1:0` and configure that port for first launches, or listen on
  `127.0.0.2:<port>` beside a running sidecar for the relaunch after a kill
  (`restartHoldPort`, `restartStartAll` in
  `internal/supervise/sidecar_restart_test.go`, whose comments explain why
  the bind succeeds).

## Parallelism

- **Acceptance tests run in parallel.** Every untagged top-level test in
  `test/acceptance/` calls `t.Parallel()` first. A test stays serial only
  for one of these reasons, stated in its doc comment:
  - it calls `t.Setenv`, which panics in a parallel test;
  - a port it handed a subprocess (picked for it, or freed when it exited)
    must stay unbound or refuse connections. The pick's reservation leaves
    this open only to a process that does not reserve band ports binding
    the port by number, or, in the band fallback, a `:0` listener or
    outgoing connection the kernel hands it. A port no subprocess binds is
    no reason: reserve it with `testkit.ReserveClosedPort` and run in
    parallel;
  - it has a tight timing window (a latency bound, catching a snapshot
    inside a batch) that parallel load can miss;
  - it closes an in-process listener and then dials it: a parallel test's
    forked child can hold the descriptor until it execs, so the dial
    connects.

  The package's `TestMain` caps the default `-parallel` at 8
  (`capDefaultParallel`), because Go's default follows the host's CPU count
  rather than the quota the tests run under. An explicit `-parallel` flag is
  used as given.
- **A parallel subtest creates its own deadline.** Create a context deadline
  where its work runs: in a parallel subtest, right after `t.Parallel()`.
  Never create one in a parent and hand it to `t.Parallel()` subtests, and
  never use one after a `t.Run` whose subtests are parallel: they start
  only after the parent's body returns and then wait for a slot, so the
  deadline runs down while nothing happens (`matrixContext` in
  `test/acceptance/visibility_matrix_test.go`).
  `TestParallelSubtests_TakeTheirOwnDeadlines` scans the package's source
  for a parallel function literal naming an outer context; review checks a
  context reached through a closure the parent built, and one used after a
  parallel `t.Run`.
