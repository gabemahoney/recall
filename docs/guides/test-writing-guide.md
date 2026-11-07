# Test writing guide

How to write tests in this repo. The review checklist is
[test-review-guide.md](test-review-guide.md).

## Where tests live

| Kind | Location | Runs with |
|------|----------|-----------|
| Unit tests | Next to the code (`internal/<pkg>/*_test.go`) | `go test ./...` |
| Acceptance tests | `test/acceptance/` | `go test ./...` (untagged tier) |
| Release-tier acceptance | `test/acceptance/` with `//go:build release` | `make release-validate` only |
| Full-scale seeded Topic regression | `testkit/topic_lock_seeded_test.go` with `//go:build release` | Scoped command under [Topics](#topics); no sidecars |
| Live llama-server probes | `internal/llm/`, `test/acceptance/` with `//go:build integration` | `go test -tags integration`, against the server `RECALL_LLM_INTEGRATION_URL` names (see below) |
| Shared scaffolding | `testkit/` | imported by the above |

Every test package links `testkit/proctmp`: a package whose tests do not
import `testkit` blank-imports it (see "Temp dirs must not leak" below).

Untagged `go test ./...` must NEVER dial real backends, require a GPU, or
touch release state directories. Tests that need the real TEI or
llama-server sidecars carry the `release` or `integration` build tag. The
integration tests dial the llama-server `RECALL_LLM_INTEGRATION_URL`
names, meant to be a scratch server. Unset, they fall back to
`RECALL_LLM_ENDPOINT` and then to the production default,
`127.0.0.1:8081`, the live chunker on a host running a recall stack. The
one untagged real-backend test, the TEI smoke test
(`internal/embed/tei/smoke_test.go`), skips unless `RECALL_TEI_SMOKE_URL`
names a TEI endpoint.

**Untagged tests never reach a live sidecar.** recall resolves the
embedder's URL from `RECALL_TEI_ENDPOINT` and the chunker's from
`RECALL_LLM_ENDPOINT`. Unset or empty, each falls back to its production
default (`127.0.0.1:8080`, `127.0.0.1:8081`), where a host running a recall
stack serves its live sidecars. Serve's chunk and summary workers, and the
availability probe every status and query runs, call the chunker whatever
the embedder tier. So every test environment pins both variables to
`testkit.ClosedSidecarEndpoint`, a loopback port where a connection is
refused at once:

- `testkit.HermeticRecallEnv(base)` is the one builder of a
  test-launched recall child's environment. Over `base` (typically
  `os.Environ()`) it strips the recall tier, sidecar and config
  overrides, pins both sidecar endpoints closed along with the config,
  secrets and default-state-directory locations, and primes the fake
  embedder tier. Every launcher that starts recall from the test
  process's environment builds on it: testkit's (`testkit.StartServe`,
  `RunCLI` and the other serve and CLI runners) and the acceptance
  suite's (`serveEnv` in `test/acceptance/`, and `hermeticCLIEnv` on top
  of it). `TestHermeticRecallEnv_BuildsOnBase` tests its strip and pin,
  with the pinned and stripped names unset, empty or on another value in
  `base`, and with the sidecar endpoints on their production defaults
  there. A launcher appends its
  child's own entries after it (the last entry wins) and never
  re-implements the strip and pin.
- The supervisor harness (`testkit.NewSupervisorHarness`), which builds
  its environment from scratch, and the install fixture's `make` run with
  a `HelperBin` append `testkit.ClosedSidecarEnv()`.
- The eval harness is built into a binary and does not import testkit.
  Its `sanitizedEnv` (`test/eval/harness/exec.go`, checked by
  `TestSanitizedEnv_PinsConfigIsolation`) and the eval planner's `recall`
  wrapper script (`test/eval/harness/wrapper.go`, checked by
  `TestWrapperPinsSidecarAndConfigEnv`) pin `sidecarpin.ClosedEndpoint`
  (package `testkit/sidecarpin`, which imports nothing), the constant
  `testkit.ClosedSidecarEndpoint` is defined as.
- `cmd/recall`'s `TestMain` (`cmd/recall/testmain_test.go`) pins them for
  every test in the package and every re-exec'd child. It also sets the
  one-shot probe deadline to the backstop (see "Wait on an observable
  condition under a wall-clock deadline" under
  [Core principles](#core-principles)).
- Any other test that runs recall code in process (such as
  `serve.OpenRuntime`) calls `testkit.SetClosedSidecarEnv(t)`.
- A new process-launching helper builds on `testkit.HermeticRecallEnv`
  (or, with an environment built from scratch, appends
  `testkit.ClosedSidecarEnv()`) and checks the child's final environment
  before starting it: `testkit.CheckSidecarEnv(env)` returns the refusal
  as an error, and `testkit.RequireSidecarEnv(t, env)` fails the test
  with it.

The launchers enforce the pin. Each of testkit's launchers (`StartServe`
and the other serve runners, `RunCLI` and the CLI status and outcome
runners, `RunCLIPoster`, `RunCLIPosterHelp`, `SpawnStandaloneCLI`, the
matrix deployment's `StartExpectingRefusal`, the supervisor harness's
launches of the hook binary, the install fixture's helper run) and every
recall launch in `test/acceptance/` (`startServe`, `runRecallArgv`,
`runServeExpectingExit`, the `mcp-stdio` bridge launchers and each
one-off `exec.Command`) runs `CheckSidecarEnv` on the child's final
environment, after every override, with the last entry for a name
winning as `os/exec` applies it. It starts no child whose
`RECALL_TEI_ENDPOINT` or `RECALL_LLM_ENDPOINT` is unset, empty, or on
port 8080 or 8081 on any host. The check only reads the environment; it
dials and binds nothing.

The environment is the only way a child learns a sidecar URL: recall has
no endpoint flag. The exception is `recall supervise run`, which gives
the serve it runs endpoints built from the supervisor config's
`embedder.port` and `chunker.port`, whatever its own environment holds.
So the supervisor harness also checks the supervisor config its child
would read (under `XDG_CONFIG_HOME`, else `$HOME/.config`) and refuses
one that leaves a sidecar port to its default or puts it on 8080 or
8081; the harness's config takes free ports
(`testkit.WithSupervisorFreePorts`). The respawn-loop kit runs only that
config check, because what it starts passes no sidecar variable on to
recall.

A `-tags release` or `-tags integration` build is exempt from the port
rule only (`testkit/sidecar_tier_release.go`,
`testkit/sidecar_tier_integration.go`): the release harness serves the
real sidecars, and an integration test targets a live one. Both still
refuse an unset or empty endpoint, so a test in either tier that
launches a recall child sets both endpoints explicitly. A release test
never hard-codes the real embedder's per-input limit: it reads
`max_input_length` from TEI's `/info` (`testkit.ReleaseTEIMaxInputLength`,
`testkit/release_tei_probe.go`) and sizes its inputs from that.

A test that wants a sidecar opts in explicitly: it starts a fake
(`testkit.StartFakeTEIServer`, `testkit.StartFakeLlamaServer`) and sets the
variable to the fake's `URL` after the pin, through `ServeOptions.Env` (the
later entry wins) or `t.Setenv`. With no fake, status depends on the
embedder tier. Under the fake embedder, the harness default, which embeds
in process, query stays operational and ingest is down with
`availability.ReasonChunkerDown`. Under the TEI embedder the closed TEI
endpoint is down too, and `availability.ReasonEmbedderDown` takes both
query and ingest. No test sets either variable to empty, which restores
the production default (the launchers refuse such a child), and no test
binds or dials port 8080 or 8081.

## Core principles

- **Use the testkit fakes.** Use `testkit` harnesses, the fake
  embedder (`testkit.EmbedderFake`), and real filesystem state directories.
  To prove an operation sends the embedder nothing (as name lookup must),
  read `FakeTEIServer.EmbedRequests()` before and after it.
  A full embedder outage is `SetHealthy(false)` (the `/info` probe) plus
  `SetEmbedOutage(true)` (`/embed` answers 503); the two are independent.
  `testkit.StartDegradedDeployment` (`testkit/degraded_deployment.go`)
  starts serve in a connector deployment with the embedder's `/info` probe
  off (add `SetEmbedOutage(true)` for a full outage); its accepted caller is
  `testkit.DegradedAcceptedBot`.
  `FakeTEIServer.EmbedRequestLog()` records every `/embed` request with
  its input count, its `truncate` field and the status answered; to prove
  a request forbade truncation, or left the field out, assert its
  `Truncate` is `testkit.TEITruncateFalse` or `testkit.TEITruncateAbsent`.
  `SetInputLimit(n)` refuses whole, with TEI's 422, any `"truncate": false`
  request holding an input over `n` bytes (`n <= 0` clears it), and
  `SetOverloaded(true)` makes `/embed` answer TEI's 429; the
  `FakeTEIServer` type comment in `testkit/faultsidecars.go` gives the
  precedence.
  The deterministic fake (`internal/embed/fake`) has its own in-process
  controls: `SetInputByteLimit(n)` refuses an over-limit
  no-truncation call whole with a 422, `ArmRefusal(marker)` refuses whole
  any call holding an input that contains the marker,
  `ArmChargedFailure(marker)` fails it as a malformed embedder answer,
  and `ReleaseInjection()` stops both markers. A test driving `recall` as
  a subprocess with `RECALL_EMBEDDER=fake` sets the same controls through
  the `RECALL_FAKE_*` variables
  ([Test seams](../operator/serve.md#test-seams)); the fake's package
  comment gives each failure's class and the order of the checks.
- **Bound each Topic acceptance operation from its own start.** Hold
  `t.Context()` across setup, restarts, waits and calls; never share a bounded
  context across them, because earlier work spends later calls' allowance.
  Every operation and wait must have its own bound. Testkit's one-shot CLI
  runners use `testkit.SurfaceCallTimeout` (two minutes per child); MCP runners
  bound each dial and call. A caller's context can end either sooner.
  Pass `topicStepCtx(t)` directly to one operation with no bound of its own,
  such as a state read, in-process call or direct SDK call.
  `testkit.SetSurfaceCallTimeout` overrides the process-wide CLI bound until
  cleanup for deadline tests: use it only in serial tests, with no
  `t.Parallel` in the test or its ancestors and no unrelated calls running.
- **Wait on an observable condition under a wall-clock deadline.** A test
  that waits for a goroutine, a process or a file blocks on a signal the
  code exposes, or else polls the condition it needs (a flag, a count, a
  snapshot) and fails at a `time.Now` deadline with a message that says
  what it waited for. Never wait by a fixed `time.Sleep`, a fixed count of
  `runtime.Gosched` yields or a fixed number of retries: each is an
  unstated time budget that host load uses up. The deadline never reads a
  test clock, and no assertion depends on how long the wait took.
  A deadline is a backstop, far beyond what the code needs (a minute, not
  a second). That covers a deadline a harness or test inherits as well
  as one it sets: a harness or test that builds production code in
  process and keeps the code's own deadline (serve's 500 ms per
  availability probe, which an `availability.Probes` with `Timeout` left
  zero uses), or borrows that deadline for a check of its own, makes the
  test's outcome depend on host speed, so it sets a backstop instead.
  Probes that must answer (up, a bare reason, or a read's records or
  error) use `testkit.ProbeBackstopTimeout` (`testkit/probe_backstop.go`)
  as their `Probes.Timeout` and as the bound of the context they run
  under. The context a probe runs under is bounded no sooner than its
  `Probes.Timeout`: a probe stops at the earlier of the two and reports
  its timeout result, so a shorter context is the limit load meets. Only
  a test of the deadline itself keeps serve's deadline or a short
  `Probes.Timeout`, and it asserts the timeout result (down, or the
  reason's `availability.FormatTimeoutReason` form), never up or the bare
  reason (`TestFakeTEIServer_SetHang_ExceedsProbeTimeout_ButEmbedStillWorks`
  and `TestFakeLlamaServer_SetHang_ExceedsProbeTimeout` in
  `testkit/faultsidecars_test.go`). To tell whether a request waited on a
  fake sidecar's hang, a test reads the fake's `HangWaits()`, not how long
  the request took (`TestFakeLlamaServer_Completion_IgnoresHealthFaults`).
  Code run in process gets the backstop through a seam that sets its
  `Probes.Timeout`. The one-shot CLI commands (`recall query`,
  `recall annotate`, `recall status`) open their provider through
  `openOneshotAvailability` (`cmd/recall/oneshot.go`), which passes
  `serve.WithOneshotProbeTimeout` while the package variable
  `oneshotProbeTimeout` is set. Production never sets it. `cmd/recall`'s
  `TestMain` sets it to `testkit.ProbeBackstopTimeout` before any test
  runs, so every in-process one-shot command and every re-exec'd child
  gets the backstop, and an in-process status asserts the bare reason
  (`TestPackageEnv_SidecarEndpointsClosed` in
  `cmd/recall/testmain_test.go`). A test that needs another value (serve's
  500 ms default) saves `oneshotProbeTimeout`, restores it at cleanup and
  stays serial, with no `t.Parallel` in it or its subtests
  (`TestOneshotAvailability_ProbeTimeoutSeam`). An in-process serve
  surface sets `Timeout` on the probes `Runtime.BuildAvailabilityProbes`
  returns (`startRecallSurface` in `cmd/recall/mcpstdio_protocol_test.go`).
  In-process code with no such seam gets one added (an option that sets
  its `Probes.Timeout`, as `serve.WithOneshotProbeTimeout` does); a test
  never re-runs it to get past a probe timeout instead.
  Tests of a real serve process retain its 500 ms probe deadline and
  reason precedence (upgrade, database, embedder, chunker; `Aggregate`
  in `internal/availability/aggregator.go`). For stable fixtures,
  `untilProbesAnswer` and its status wrappers in
  `test/acceptance/status_probe_deadline_test.go` reread timeout forms or
  an unreadable supervisor under a wall-clock deadline. Judge the final
  sample as read, including persistent timeouts, with exact state, counter
  and parity assertions. `reasonOrItsTimeout` accepts the expected bare
  reason or its default-deadline timeout form. Opt into
  `connectorBlockMissing` only when the fixture guarantees that block.

  An upgrade timeout can omit the block without a timeout reason.
  Opt into `upgradeBlockMissing` (or `readStatusForAssertion`'s
  `expectUpgrade`) only for an independently known seeded or held upgrade
  row. Never use missing-block recovery across a real transition. For
  progress assertions, `upgradeProgressHold` in
  `test/acceptance/upgrade_durable_progress_test.go` holds the second Embed
  after the first durable batch. Independently verify `0 < Done < Total`
  and the seeded total, then keep the hold through all status rereads.
  Release Embed and use the pre-flip hold for `Done == Total`; release
  that hold only after terminal assertions, then verify row deletion.
  Persistent absence and incorrect counters or flags must still fail.

  Pass the known wire format to `rawStatusUntilProbesAnswer`: CLI `--json`
  and MCP status text must decode as JSON objects before retry
  classification. Read/decode errors and non-object JSON stop immediately,
  even with timeout text.
  Redaction checks scan every raw sample in the read callback, including
  invalid or discarded samples. Retain the original bytes for final
  key, rendering and parity assertions.

  Query recovery is an explicit opt-in via `queryUntilProbesAnswer` and
  its functional wrappers in `test/acceptance/status_embedder_down_test.go`.
  Under the same bound, retry only the default-deadline database timeout,
  plus the embedder timeout when a page is required. An expected refusal's
  own timeout form satisfies its reason check. Judge other refusals and
  errors immediately. Retain each surface's first successful result and
  request ID without replaying it.
  For exact log assertions, use `loggedQueryUntilProbesAnswer` or
  `loggedSurfacePage` in `test/acceptance/query_probe_log_test.go`: validate
  every attempt's ID placement and exact log/result effects before retry.
  With capture ON, fresh attempts have unique IDs and one new log row each;
  continuations keep the original ID, attribution and latency, leave a
  refused chain unchanged, and append exactly the delivered results on
  success. Capture OFF keeps both whole tables empty after every attempt.
  Preserve exact invocation-log assertions; shared runners remain
  single-attempt.
  A real-serve query run only for its side effect accepts a probe's refusal
  when the refusal has that effect too (`probeRefusalReason` in
  `cmd/recall/secrets_test.go`).

  A test of the deadline itself that also needs the healthy probes ranked
  above the hung one to answer reads again only while one of them shows
  its timeout form (`outrankingTimeoutSign` in
  `test/acceptance/status_sqlite_down_and_hang_test.go`). A check the
  test makes itself, even against a real sidecar, uses the backstop.
  A window the code's
  own schedule sets is counted from the observed event that opens it, not
  from the test's action: a relaunch is
  awaited for the logged backoff plus slack from the logged exit, not
  from the kill (`RespawnLoopKit.WaitSupervisorExit` and
  `WaitSupervisorRelaunch` for the loop log; `supWaitExitLogged` and
  `supWaitRelaunchLogged` in `internal/supervise/supervisor_test.go` for
  the supervisor log). A claim that B happens because of A (serve
  launches once both sidecars are ready) is checked by the order of the
  log lines recording A and B, never by a latency bound between them.
  When an outcome hinges on a race the test does not control (a healthy
  sidecar's readiness against a short `readiness_bound`), read from the
  log which way it went and, after reaping that run's processes
  (`SupervisorHarness.Reap`), run again with a longer bound under a
  deadline, rather than assert a result load can flip (`startDegradedRun`
  in `internal/supervise/sidecar_start_test.go`).
  When the order of goroutines is what is under test and the code
  exposes no signal to wait on (a writer that unwinds after a cancel, a
  call held in a pause), run the test in a `testing/synctest` bubble.
  Step with `synctest.Wait`, which returns once every other goroutine in
  the bubble is blocked or has exited, or let bubble time pass, which
  advances only while every goroutine in the bubble is blocked, so no
  step depends on the wall clock or host load
  (`cmd/recall/serve_teardown_test.go` and
  `internal/embed/fake/fake_test.go` do this).
  A tool call through the `recall mcp-stdio` bridge can come back as the
  bridge's own `recall serve unavailable, retrying` tool error while the
  bridge dials serve, even with serve up on a loaded host. Acceptance tests
  call tools with `callTool` (`test/acceptance/mcp_stdio_test.go`) or
  `callToolRaw` (`test/acceptance/mcp_helpers_test.go`), which call again
  on the same session while that is the answer, for up to a minute. A step
  that must observe the outage makes exactly one call with `callToolOnce`
  (as `assertServeUnavailable` in
  `test/acceptance/mcp_stdio_failure_test.go` does).
- **Surface parity is testable.** A capability change that touches CLI
  or MCP behavior should be exercised through the shared runners
  (`testkit`'s `RunCLI`/`RunMCP` query runners with `CheckEquivalence`,
  the `RunCLIStatus`/`RunMCPStatus` status runners with
  `CheckStatusEquivalence`, and the `RunCLIPoster`/`RunMCPPoster` poster
  runners, or `RunPoster` for both, with `CheckPosterEquivalence`, for
  every poster operation: `PosterOpList`, `PosterOpGet` and
  `PosterOpLookup`, whose request carries `Name` and `Exact` and whose
  decoded page is `PosterResult.LookupPage`, and the membership reads
  `PosterOpConversations` (request `PosterID`, decoded page
  `PosterResult.ConversationsPage`) and `PosterOpMembers` (request
  `Conversation`, decoded page `PosterResult.MembersPage`), for which
  `PosterOp.IsMembership` is true; declare the caller of a membership
  read with the caller siblings `RunCLIPosterCaller`/`RunMCPPosterCaller`;
  `PosterResult.NextCursor()` returns the resume cursor of a list,
  lookup or membership page, and `PosterResult.MembershipKeys()` and
  `PosterResult.MembershipPaging()` a membership page's entry keys and
  its `has_more` and `more_beyond_budget`; the
  poster name tables `PosterParamSpellings` and `PosterOperations` map each
  CLI flag, positional and command to its MCP parameter and tool) so
  both surfaces are asserted equivalent, not through one surface only
  (see
  [engineering-best-practices.md — Surface parity](../architecture/engineering-best-practices.md)).
- **Ranked pages compared across reads come from a settled serve.** A
  test that compares lexical, semantic or hybrid query pages read at
  different moments from running serves (two transports, two surfaces,
  two callers, or serves started in turn on one state dir) starts serve
  on a state dir with no queued work: `prepareSettledStateDir`, or
  `loadSettled` when it also looks up loaded items
  (`test/acceptance/serve_lifecycle_test.go`). `testkit.Load` leaves
  chunk work pending even with `DrainFull`, which drains embed rows only
  (with no `Drain` option, embed work stays pending too), so serve's
  workers write while the test reads. A chunk row written into the
  shared `search_fts` shifts BM25's whole-index statistics: the same
  item's lexical score differs between reads, and a hybrid page can
  reorder. `loadSettled` drains every queue and fails unless no work of
  a kind serve's workers drain is left (`requireNoServeWork`).
- **MCP wire shape is read off the wire.** The go-sdk client fills in what a
  result lacks (it reads a missing `resultType` as `"complete"`), so a test
  of which fields an MCP result carries reads the raw JSON-RPC response:
  `rawStdioClient` (`cmd/recall/mcpstdio_protocol_test.go`) in process, or
  `spawnRawBridge` (`test/acceptance/mcp_stdio_protocol_test.go`) through
  the real binaries. A result is checked against the protocol revision's
  official JSON schema, vendored verbatim in `cmd/recall/testdata/`
  (`mcp-schema-2026-07-28.json`).
- **Status shapes come from the testkit key sets.** Every new status
  field or block gets its key constants and key sets in
  `testkit/status_shapes.go` and is walked by `CheckStatusEquivalence`
  (`testkit/statusrunner.go`); no test asserts a status shape ad hoc.
  Key sets are per caller tier (`StatusTopLevelKeysRefused`,
  `StatusTopLevelKeysAccepted`, `StatusTopLevelKeysAdmin`,
  `StatusTopLevelKeysDisabledRows`, the config-problem and
  visibility-config-missing caller sets, `StatusTopLevelKeysOpenMode`),
  with the caller block's (`CallerKeysStateOnly`, `CallerKeysAccepted`,
  `CallerKeysAcceptedZeroVisible`), the rows' (`ConversationKeysAccepted`,
  `ConversationKeysAdmin`, `ConversationSnapshotKeys`) and the upgrade
  object's (`UpgradeProgressKeys`, `UpgradeProgressKeysRedacted`);
  compose a deployment's extra blocks with `StatusKeysWith`, never by
  hand. The Topic block (`StatusFieldTopics`) is one of them: a tier whose
  callers get it composes it with `StatusKeysWith`, and `testkit` names the
  tiers that do (`StatusTopLevelKeysOwner`, `...OwnerNoRows`,
  `...AdminTopics`, the `...DisabledOwner` and `...DisabledAdmin` sets, the
  `...VisibilityConfigMissingOwner` and `...VisibilityConfigMissingAdmin`
  sets and `...ConfigProblemAdminTopics`, each with a NoRows form where it
  has rows). They are owners in enforced and disabled modes, an owner
  without `visibility.yaml`, and admin, under a config error too. Open
  mode, refused callers and undeclared callers never carry the block, so
  their sets are unchanged, and `StatusScopedKeys` includes it. The block's
  own keys are `TopicsStatusKeysOwner` and `TopicsStatusKeysAdmin` (the
  `TopicsField*` constants). Only admin during the Topic re-embed phase uses
  `TopicsStatusKeysAdminPhase`, composed with `StatusKeysWith` from the admin
  keys and `TopicsFieldReembedPhase`; its nested keys are
  `TopicsReembedPhaseKeys`. The table lines are the formats
  `StatusTableTopicsOwnerFormat` and `StatusTableTopicsAdminFormat`
  (`StatusTableTopicsPrefix` starts either); admin's optional phase line is
  `StatusTableTopicsReembedPhaseFormat`, directly after its Topics line and
  before supervisor. `CheckStatusEquivalence`
  compares the block exactly, with no age tolerance, and names a
  divergence by its path (`topics.not_yet_searchable` or
  `topics.reembed_phase.awaiting`). A test that needs
  the Topic status read to fail, overrun the probe deadline or panic uses
  core's seam `core.SetTopicsStatusHook` (`internal/core/export_test.go`)
  and adds no hook of its own. Caller-scoped status is asserted per tier through the status
  runners' caller siblings (below), usually over the connector-deployment
  status fixture (`testkit.StartStatusDeployment`). Its default
  `membership_max_age` is `testkit.StatusFixtureMembershipMaxAge` (24h)
  for slow acceptance runs. Explicit `MatrixOptions.Visibility` replaces
  that default; use it when testing membership expiry. Admin-only fields
  (row `lag`, upgrade done and total, Topic phase progress) are asserted
  present for admin and absent for every other tier, and the caller-scoped keys
  (`StatusScopedKeys`) absent in open mode. A row's `lag` and snapshot
  age are compared across surfaces within `StatusAgeTolerance`, which
  `CheckStatusEquivalence` applies; every other value compares exactly.
  A test that compares status read from a running serve on both
  surfaces keeps serve's state still between the reads (a
  `cycle_interval` long enough that only the cycle the test waited for
  runs, or a cycle held in a long Retry-After wait), or else clears
  every stamp a cycle writes before comparing: each connector's
  `last_successful_cycle_at`, each row's `last_sync_at` and its
  snapshot's `last_attempt_at` and `last_successful_at`, not only the
  one seen to diverge.
  In process, a status test scopes `core.Status` with the audience
  `core.Deployment.StatusAudience` builds on a resolved deployment, and
  injects the time `lag` and snapshot age are measured at through
  `core.Deployment.Clock`. In-process CLI tests in `cmd/recall` set
  `statusClock` with `testkit.NewTestClock` after fixture preparation to
  hold caller freshness, lag and snapshot age constant across invocations.
  It defaults to nil, preserving the production wall clock. Save its prior
  value and restore it with `t.Cleanup`; keep the test and its subtests
  serial, with no parallel ancestor. Deadlines still use real time.
- **Caller declarations go through the runners.** In capability, parity
  and refusal tests, never hand-build a `--principal` flag, a child
  environment or the MCP principal header. The exception is a test whose
  subject is the declaration mechanism itself: the flag surface
  (`cmd/recall/principal_flags_test.go`), argv redaction
  (`TestInvocationLogCLI_PrincipalValuesRedacted`), or the bridge's own
  forwarding (the `bridgeDeclaration` seam in
  `test/acceptance/mcp_stdio_test.go`); those build the carrier by hand
  because the carrier is what they assert. Declare the caller as a `testkit.SurfaceCaller` (`CallerLiteral`,
  `CallerEnv`, `CallerEnvUnset`, `CallerEnvWithoutFlag`; the zero value
  declares nothing) on `SurfaceRequest.Caller` or `RefusalOp.Caller`,
  or pass it to the status siblings (`RunCLIStatusCaller`,
  `RunCLIStatusOutputCaller`, `RunMCPStatusCaller`,
  `RunMCPStatusTextCaller`, `StatusCaller`) or the poster siblings
  (`RunCLIPosterCaller`, `RunMCPPosterCaller`). Tests that inspect a full
  outcome, accepted or refused, use the raw-outcome runners
  (`RunCLIQueryOutcome`, `RunCLIAnnotateOutcome`, `RunMCPQueryResult`,
  `RunMCPAnnotateResult`, and `RunCLICommandOutcome` for a CLI command
  with no dedicated runner, such as `poster get`); a session whose header changes between
  calls uses `DialMCPHTTPCaller` and `MCPCallerSession.SetCaller`. The
  mapping per surface and the redaction contract (runner errors show
  `CallerRedactionMarker`; raw outcomes are unredacted) are in the
  `testkit/surfacecaller.go` file comment.
- **Secrets only through the named variable.** An admin secret is
  generated at run time (`crypto/rand`), never a constant, never
  printed, and declared only with `CallerEnv` (the `--principal-env`
  form), never `CallerLiteral`, so it never reaches argv.
  `CallerLiteral` is for non-secret values such as placeholder poster
  IDs and run-time wrong secrets.
- **A leak scan masks chance matches first.** Check the field that may
  carry the value itself (on the value or its decoded form) first; the
  masked scan proves the value appears nowhere else. A test that
  scans output for a forbidden value as a plain substring (such as an
  upgrade count redacted for a non-admin tier) first masks the random or
  growing values that can contain it by chance: a refusal's `request_id`
  UUID, any number with more digits than the forbidden one (a snapshot's
  `age_seconds`), and any file path under the per-process temp dir
  (`recall-tmp/proc-<random>/`, so every `t.TempDir` path), in each form
  the output holds it (bare, and quoted inside a message). A more
  distinctive seed does not fix this; any digit string can turn up
  inside a UUID, a long number or a temp path. The mask covers only
  values that can never be the forbidden form itself, so it hides no
  leak (`redactionUnrelated` and `assertNoRedactedLeak` in
  `test/acceptance/status_upgrade_redaction_test.go`; in
  `internal/core/visibility_test.go`, `assertStatusV` checks the fields
  and `assertUpgradeCountsV` with `visStatusPathsV` runs the masked
  scan).

## Repo-specific contracts

- **No fixture literals outside testkit.** Scope: the testkit
  acceptance corpus (`testkit/testdata/corpus/`) and the JSONL connector
  fixtures (`testkit/testdata/jsonl/`), enforced by `testkit/lint_test.go`.
  Never embed a corpus channel name, author, external ID, timestamp, or
  distinctive text fragment, or a JSONL fixture poster, conversation or
  message ID, name, or conversation token, as a literal in a test file
  outside `testkit/`. Use (or add) a named constant exported by
  `testkit` (`testkit/constants.go`, `testkit/jsonl_fixtures.go`). A new
  fixture family registers its distinctive literals in the meta-test's
  deny-set (`buildDenySet`), as the JSONL family does with
  `AllJSONLIDLiterals` and `AllJSONLTextLiterals`.
- **Name lookup uses the name-lookup fixture.** Every test of
  name matching or name lookup takes its posters, names, IDs and
  queries from `testkit/name_lookup_fixture.go`: the sets
  `NameLookupMainSet`, `NameLookupMyccSet`, `NameLookupTwinSet` and
  `NameLookupFloatTieSet` (all in `NameLookupSets`), the queries `NameLookupQuery*` (all in
  `NameLookupQueries`), and the poster, name and ID constants. Pure
  matcher tests use a set's `MatcherPosters` or `MatcherPoster`;
  store-backed tests load a set with `LoadNameLookupSet`, and serve or
  surface tests get a state directory from `PrepareNameLookupState`.
  The fixture is read-only for consumers: a new case is added there,
  with its hand-derived outcome. Its poster names and ID literals are
  in the deny-set through `AllNameLookupNameLiterals` and
  `AllNameLookupIDLiterals` in `buildDenySet`. Short query fragments
  are not in the deny-set, but tests still use them only through the
  constants. Fixture constant
  identifiers name a role, never a person's name, because the lint
  matches identifiers too. The matcher's rules are in
  [name-matching.md](../architecture/name-matching.md).
- **The query poster filter uses the poster-filter fixture.**
  Every test of `--poster` / `poster` and `matched_posters` takes its
  posters, names, conversations, messages and filter values from
  `testkit/poster_filter_fixture.go`: the `PosterFilter*` poster and
  name constants, the messages (`PosterFilterMessages`,
  `PosterFilterMessagesBy`, `PosterFilterThread`), the rename scripts
  (`PosterFilterScriptRenameAway`, `PosterFilterScriptRenameBack`,
  `PosterFilterScriptMidChain`, applied with `PosterFilterApplyScript`)
  and the expected outcomes (`PosterFilterCases`, each a
  `PosterFilterCase` with its matched posters, `PosterIDs` and
  `Messages`, and `PosterFilterSharedNameAfterMidChain`). In-process
  tests load it with `LoadPosterFilter`; serve and surface tests get a
  connector deployment with fresh membership from
  `PreparePosterFilterState` and put the value on
  `SurfaceRequest.Poster` (nil means the filter is unused; a non-nil
  empty value reaches each surface's validation), and
  `CheckEquivalence` compares `matched_posters` and each envelope's
  `posters` (an absent field differs from an empty list, a null
  `names_at_ingest` from `[]`, and a null `current_name` from a
  value). A demo transcript shows the command a user would type with
  `testkit.CLIQueryCommandLine`, rendered from the runners' own argv
  (a caller declared through a variable shows only its name). The
  fixture is read-only for consumers: a new case is added there, with
  its hand-derived outcome. Its literals are in the deny-set through
  `AllPosterFilterIDLiterals` and `AllPosterFilterTextLiterals`.
- **No inline YAML, JSON or JSONL in test files.** Scope: config files
  and JSONL connector sources. Build JSONL records as
  `testkit.JSONLRecord` values from constants and render them with
  `testkit.RenderJSONLRecords` (records to append) or
  `testkit.RenderJSONLFile` (a whole file with its header); use the
  `JSONLScript*` append scripts and `testkit.JSONLMalformedCases` for
  the scripted and malformed cases. A JSONL fixture file changes
  together with its spec in `testkit/jsonl_fixtures.go`, or the
  two-way drift check fails. Build `connectors.yaml` with the
  `testkit.Connectors*` builders and pass it to serve through
  `ServeOptions.Connectors` (the family is described in the `testkit`
  package comment). Build `visibility.yaml` with the `testkit.Visibility*`
  builders (`VisibilityAbsent`, `VisibilityEmpty`, `VisibilityEnforced`,
  `VisibilityDisabled`, `VisibilityWithMembershipMaxAge`,
  `VisibilityPresent` with a `testkit.VisibilitySpec`, the
  `VisibilityInvalid*` variants listed by
  `testkit.AllVisibilityInvalidFixtures`, and
  `VisibilityInvalidDisabled`) and the cross-file-invalid
  `testkit.ConfigPair*` pairs listed by
  `testkit.AllConfigPairInvalidFixtures`, and pass the file to serve
  through `ServeOptions.Visibility` or to `testkit.Load` through
  `Options.Visibility`. Build `topics.yaml` with the
  `testkit.TopicsConfig*` fixtures (`TopicsConfigAbsent`,
  `TopicsConfigEmpty`, `TopicsConfigWith` with a
  `testkit.TopicsCapsSpec`, `TopicsConfigOnlyKey`, the valid variants
  listed by `testkit.AllTopicsConfigValidFixtures`, the
  `TopicsConfigInvalid*` variants listed by
  `testkit.AllTopicsConfigInvalidFixtures`, the named spellings, the
  precedence, same-class and sum-rule fixtures, and the CE-15 scenarios
  listed by `testkit.TopicsConfigCE15Scenarios`), and pass the file to
  serve through `ServeOptions.TopicsConfig`, to `testkit.Load` through
  `Options.TopicsConfig`, or to `testkit.StartVisibilityMatrix` through
  `MatrixOptions.TopicsConfig`; a nil `TopicsConfig` leaves the state
  directory's `topics.yaml` untouched. Review enforces this rule; no lint
  does.
- **Topic store queries assert their plans; pinned migrations stay
  frozen.** A store query on a Topic access path asserts its query plan
  with `assertTopicPlan` in `internal/store/schema_plan_test.go`, and
  adds or matches a case in `TestTopicPlan_AccessPaths`, whose case
  table is the access-path table. Never edit migrations 015 or 016
  (their digests are pinned); a missing index takes a new forward
  migration with the next free number, documented as a schema exception.
- **Connector logic is tested in-process on the test clock.** A test
  of connector behaviour loads its state with `testkit.Load` and
  `Options.JSONL`, then drives `Handle.JSONL` (cycles, appends,
  rewrites, `Restart`, `DrainQueues`), never a `recall serve` process
  or the wall clock. Time moves only through the harness's
  `testkit.TestClock`. Contract and runner tests that need a scripted
  source use `testkit.FakeConnector` and `testkit.ConnectorRig`; tests
  of the optional render step use `testkit.FakeRenderer` (with
  `core.WithRenderer`) or `testkit.FakeRenderingConnector` (through the
  runner). The fake also scripts the runner's optional hooks: a
  rate-limit report (`SetRateLimit`), a cycle condition
  (`SetCondition`) and request counts (`WithFakeRequestCounts`,
  `AddRequests`, read back with `CountedRequests`);
  `testkit.NewFakeReauthConnector` adds the re-authentication hook,
  `testkit.NewFakeSelectingConnector` (`testkit.FakeSelectingConnector`)
  adds the selection view hook and records every view (`TakeViews`), and
  `SetCallHook` lets a test read state in the middle of a cycle (for
  example health while a rate limit is being waited out). The
  harness and its abilities are described in the `testkit` package
  comment (`testkit/doc.go`). The one exception is an acceptance test
  of serve's connector wiring (the scheduler, config refusals,
  status): it runs real serve through `testkit.StartServe` with a short
  `cycle_interval`, and waits by bounded polling on observable state
  only, never by sleeping a fixed time.
- **Slack connector tests use the fake Slack Web API.**
  Every test of the Slack connector, in process or through serve,
  talks to `testkit/fakeslack`, never to real Slack or the network.
  Start it with `fakeslack.Start(t, fakeslack.Options{...})`,
  passing a run-time token (`Token`) and the test clock's `Now`;
  `PageSize` and `Scenario` are optional. The fake's package comment
  (`testkit/fakeslack/doc.go`) is the reference for its methods,
  scenario, controls, fault injection, observation and how to extend
  it; extend it there rather than writing a second fake. Its IDs,
  names and texts are in the corpus-literal deny-set
  (`fakeslack.AllIDLiterals`, `fakeslack.AllTextLiterals`), so a test
  outside `testkit/` names them only through the fake's constants
  (`MessageKey` values with `TS`/`MustTS` for a message's ts). Token
  values follow the run-time secrets rule below:
  `testkit.NewSlackUserToken`, `testkit.NewSlackWrongShapeToken` with
  `testkit.SlackWrongShapes`, and for a secrets file
  `SecretsFixture.Tokens`, `WrittenSecrets.Token` and
  `WrittenSecrets.RotateToken`. Set up a Slack connector test through
  the Slack harness (`testkit/slack_harness.go`; `testkit/doc.go` has
  the reference) rather than wiring the fake, secrets file and
  connector by hand:
  - In process: `testkit.Load(t, testkit.Options{Slack: &testkit.SlackOptions{...}})`
    builds one slack instance (`ConnectorsSlack` plus
    `SlackInstanceOption` values), starts the fake on the harness
    `TestClock`, writes the token to a 0600 test-owned secrets file
    (re-read at each authentication, as serve does) and returns
    `Handle.Slack`, which drives cycles (`Cycle`, `Cycles`, `Restart`,
    `RotateToken`) and reads health, conversations and items, status
    (`Status(t, caller)`: core's status scoping over serve's own
    availability probes, on the harness clock, for any caller
    declaration; `AdminStatus` is `Status` for the run-time admin
    secret in the harness's secrets file) and the recorded per-method
    request figures (`RequestCounts`, as admin status reads them).
    Advancing the clock more than 60 minutes ages recorded counts out
    of the window.
  - The harness clock moves only when the test moves it, so by default
    a cycle takes no clock time and the backfill budget never ends a
    backfill cycle early. A test of a backfill spread over several
    cycles sets `SlackOptions.RequestClockStep`: each Web API request
    then advances the clock by that step as it is sent, so the budget
    (`Settings.BackfillBudget`) bites. Use it rather than a hand-written
    clock-advancing `Transport`.
  - Served: `testkit.StartSlackServe(t, testkit.SlackServeOptions{...})`
    runs the same instance in a real serve pointed at the fake. A
    served test reaches the fake only through
    `ServeOptions.ConnectorBaseURL`, which sets
    `RECALL_CONNECTOR_BASE_URL` (`config.ConnectorBaseURLEnvVar`) to the
    fake's loopback URL for that serve. `testkit.HermeticRecallEnv`,
    the base of every testkit and acceptance serve launcher, strips the
    variable from the inherited environment, so no other test-spawned
    serve ever carries it; a new serve-launching helper builds on it.
    `SlackServe.Restart(t)` stops that serve and starts
    a new one over the same state directory, fake and secrets file (read
    the stopped serve's output first: the new harness's output starts
    empty).
  - Later Slack work extends the harness with additive options (a
    `SlackOptions` or `SlackServeOptions` field, a
    `SlackInstanceOption`, a variant fake scenario), never a second
    harness.
  - Slack DM tests reuse the fake's DM family
    (`testkit.SlackDMListFake()`, `fakeslack.DMListScenario`), the DM
    key options and the DM caller roster (`testkit.SlackDMRoster`)
    rather than building ad hoc DM fakes; `testkit/doc.go` and the
    fake's package comment name them. A "never looked up" assertion
    reads the fake's `users.info` record (`UsersInfoIDs`,
    `UsersInfoAsked`) next to a premise that some lookup did happen.
    DM visibility is asserted through the per-path visibility runners, with
    stale membership prepared on the injected clock
    (`testkit.SlackPrepareClock`, then `SlackHarness.ServeState`),
    never by waiting. A test that then waits for a served cycle
    recorded after the last prepared one gives `SlackPrepareClock` one
    cycle step more span than it advances the clock, so the
    preparation ends a cycle step before the wall clock: cycle times
    are stored to the second, and a served cycle stamped in the same
    second as the last prepared one does not pass it, leaving the wait
    for serve's next cycle.
  - The harness runs the trailing rescan by default, as serve does:
    the first rescan follows the first steady-state pass after `Load`
    or `Restart`, and a later one becomes due only when the test moves
    the harness clock by `rescan_period` between cycles. A test that
    pins the per-cycle path alone (for example "an already-fetched
    message is never re-delivered") sets `SlackOptions.NoRescan`;
    status still shows the instance's rescan settings. Rescan tests use
    the fake's rescan variant, `fakeslack.RescanScenario()` (messages
    placed against `fakeslack.RescanWindow`, the default
    `rescan_window`), and its source-change controls: `EditText`,
    `MarkEdited` (marked `edited`, text unchanged), `DeleteMessage` and
    `DeleteThread`. An in-window rescan case also runs with
    `NoRescan` and asserts nothing reflected, so it fails without the
    rescan.

  Where the fake's behaviour mirrors a
  documented Slack detail a connector test depends on (the package
  comment has the full rules):
  - `conversations.replies` accepts the ts of the root or of any reply
    in the thread and returns that thread; the root heads every page,
    and `limit` counts replies only. A missing, malformed or unknown ts
    answers `thread_not_found`.
  - `conversations.history` with only `oldest` pages forward; with
    `latest`, or no bound, it pages backward. A cursor from one
    direction is `invalid_cursor` in the other. Connector code always
    sends explicit bounds and never depends on the page order of
    history or replies; the fake's order is chosen to catch code that
    does.
  - Classify a conversation by the `conversations.info` flags
    (`is_channel`, `is_group`, `is_im`, `is_mpim`, `is_private`), never
    by its ID prefix: the default scenario's private channel is
    G-prefixed and its group DM C-prefixed.
  - `users.conversations` for a user other than the token owner lists
    a non-public conversation only when the token owner is a member
    too.
  - New data for another feature goes in a variant scenario built from
    `fakeslack.DefaultScenario()` and passed as `Options.Scenario`;
    the default scenario gains only what no existing assertion
    enumerates (see "Extending" in the package comment).
  - A request is answered in this order: an unknown method, an armed
    429, an armed 5xx, the token check, a per-conversation error, the
    method. A 429 or 5xx armed for the next N calls therefore hits
    exactly those N, even with a revoked token.
  - `DeleteMessage` follows Slack's delete: a deleted reply is gone; a
    deleted parent that still has replies stays as a tombstone (served
    in history and at the head of its replies, subtype `tombstone`, no
    author) and its replies stay; any other deleted message is gone.
    A deleted message other than a tombstone is no
    `conversations.replies` handle: naming it answers
    `thread_not_found`.
    `DeleteThread` removes a parent and all its replies at once, and
    `conversations.replies` naming any of them answers
    `thread_not_found`.
  - `RevokeToken` is permanent: a revoked token is never accepted
    again, and recovery needs a new run-time token passed to
    `AcceptToken`.
  - The per-method counters and the request log count every request,
    including injected 429, 5xx and error answers, so an accounting
    test compares the connector's recorded counts with them directly.
- **Derive expected corpus IDs from the loaded fixture, never pin them.**
  Scope: eval-corpus fixtures under `test/eval/` resolved from a
  loaded manifest — the corpus named-constant rule does not apply here,
  because the expected ID must come from the fixture at runtime rather than
  any literal. When a test asserts on which corpus item(s) the code under
  test returns, resolve each expected ID from the same loaded manifest +
  corpus fixture the code uses — look the item up by a stable,
  human-readable key (e.g. author + channel + a text substring) at test
  setup and assert on the resolved ID. Do not hardcode a raw external ID
  (e.g. a Slack `ts`) as the expected result, even via a named constant.
  The resolver MUST fail loudly (`t.Fatalf`) on zero or multiple matches.
- **File-scope docstring.** Every test file opens with a comment stating
  the scope of the file — what it covers and, where relevant, what it
  deliberately does not. Read the target file's docstring before adding a
  test to it; add to an existing file whose scope matches before creating
  a new one.
- **Core reads pass `testkit.OpenVisibility`.** An in-process
  test that calls `core.Query`, `core.QueryPage`,
  `core.QueryPageStateDir`, `core.Annotate` or `core.AnnotateStateDir`
  with the open decision passes `testkit.OpenVisibility`, never its own
  `core.OpenVisibility()`. Visibility tests build restricted and empty
  decisions only through `core.RestrictedVisibility`, with conversation
  keys from testkit constants (`testkit.NonexistentConversation` for a
  conversation that exists nowhere) or from the test's own seeded
  fixture. The zero `core.Visibility{}` appears only in tests that
  assert the missing-decision failure. Store-package tests of the
  restriction itself use `store.Unrestricted` and
  `store.RestrictToConversations`. The rules are in
  [read-path-visibility.md](../architecture/read-path-visibility.md).
- **Caller-derived decisions come from the gate and the caller
  roster.** A test of what a declared caller sees passes
  `core.GatedVisibility` on a resolved deployment, never a
  `core.RestrictedVisibility` it built for the caller, and injects
  freshness time through `core.Deployment.Clock`, never wall time.
  Caller states come from the testkit caller roster
  (`testkit/caller_roster.go`): `testkit.CallerRoster` and
  `testkit.CallerRosterNotRecognized`, or a named entry such as
  `testkit.RosterBotFresh`, each a `testkit.CallerRosterEntry` whose
  `VisibilitySpec` or `Visibility` is the `visibility.yaml` it runs
  under and whose `Refusal`, `Admin`, `Accepted`,
  `VisibleConversations` and `VisibleTokens` are the expectation,
  computed from fixture constants. Declarations no fixture poster
  answers to are `testkit.CallerUnknownPosterID`,
  `testkit.CallerUnconfiguredInstancePosterID` and
  `testkit.CallerMalformedPosterID`; stale reads use
  `testkit.RosterStaleAfter`. Data only admin may see comes from the
  admin-only populations (`testkit/jsonl_admin_only.go`):
  `Options.AdminOnly` or `testkit.AddAdminOnlyPopulation` with the
  `testkit.AdminOnly*` populations (`testkit.AllAdminOnlyPopulations`),
  whose stored items are in `Handle.AdminOnly` and whose tokens are
  `testkit.AdminOnlyTokens`.
- **A new message read path or annotate form joins the visibility
  matrix.** The hermetic end-to-end matrix is
  `test/acceptance/visibility_matrix_test.go`. A change that adds a
  message read path (a mode, a leg, a count, a cursor form) or an
  annotate reference form adds its rows there, on both surfaces, for
  every caller state of the caller roster (`testkit.CallerRoster` and
  `testkit.CallerRosterNotRecognized`, with expectations from
  `VisibleTokens` and `Refusal`; annotate is admin only, so an annotate
  row expects admin to write and every other state
  `core.RefusalAdminCallerRequired`). Rows run on the testkit matrix
  harness (`testkit/visibility_matrix_harness.go`):
  `testkit.StartVisibilityMatrix` with `testkit.MatrixRosterGroups`
  for one deployment per roster group, and the deployment's `Query`,
  `QueryPages`, `Annotate`, `Posters`, `PosterOn`, `PosterPages` and
  `Status` runners. Membership expectations come from
  `testkit/membership_expectations.go` (`testkit.MatrixMemberships` and
  each roster entry's `MembershipScope`), never from hand-written
  lists; in-process membership tests seed a store with
  `testkit.SeedMemberships` (`testkit/membership_seed.go`).
- **Every new visibility-sensitive read path joins the matrix.** Any
  read whose answer depends on the caller's visible set (a message
  read, a membership read, caller-scoped status, a future poster
  filter) adds a leg to `test/acceptance/visibility_matrix_test.go`.
  Each leg covers a zero-visible caller (an accepted caller with an
  empty visible set, which must get empty results, never everything)
  and, where the path names a conversation or item, compares the
  caller's output for an invisible target with its output for a
  nonexistent one, byte for byte (apart from a `request_id`) on both
  surfaces.
- **Secrets are generated at run time and never shown.** Every admin secret
  a test uses comes from the testkit
  generators in `testkit/secrets.go`: `testkit.NewAdminSecret` (a strong
  value), `testkit.NewWrongSecret`, `testkit.NewWeakSecret` with a
  `WeakSecretKind` (table tests range over `testkit.WeakSecretKinds`),
  `testkit.NewAdminSecretOfLength` and `testkit.SecretWithAt` (a value
  with a chosen character at a chosen position). Never write a secret as
  a constant or literal, and never print one: not in `t.Log`, not in a
  failure message, not in a subtest name. A `testkit.TestSecret` renders
  as a fixed marker; call `Reveal` only to hand the value to the code
  under test or to compare bytes. To check that output carries no
  secret, use `testkit.AssertNoSecrets` (it reports the location and a
  count, never the value).
  - A test that needs a secrets file gets it from the testkit, never by
    building one by hand: `ServeOptions.Secrets` for a serve harness,
    or `testkit.WriteSecretsFile` with a `testkit.SecretsFixture`
    (its `Variant` covers the absent, rejected and parse-failure
    cases). Both write the file with mode 0600 in a test-owned
    directory outside the state directory, and never touch the
    developer's real config home.
  - The admin secret reaches the CLI only through `--principal-env`
    (`testkit.CallerEnv`), never `--principal` or any other argv slot.
    `testkit.CallerLiteral` is for non-secret values only (placeholder
    poster IDs, a `NewWrongSecret` value).
  - Every helper that launches a recall process keeps the isolation
    pins: `XDG_CONFIG_HOME` set to a test-owned directory and
    `RECALL_SECRETS_FILE` set (empty, or to the test's own file), so no
    child can read the developer's real secrets file;
    `XDG_DATA_HOME` set to a test-owned directory with
    `RECALL_STATE_DIR` stripped, so a child that resolves the default
    state directory (any invocation without `--state-dir`, including a
    rejected one, whose invocation-log row then goes to the default) can
    never reach the developer's real state directory; and
    `RECALL_TEI_ENDPOINT` and `RECALL_LLM_ENDPOINT` set to
    `testkit.ClosedSidecarEndpoint`, so no child reaches a live sidecar
    (see [Where tests live](#where-tests-live)). The harness pins
    `XDG_DATA_HOME` to `testkit.HarnessDataHome()`, a read-only
    directory where no state directory can be created; `cmd/recall`'s
    `TestMain` (`cmd/recall/testmain_test.go`) clears `RECALL_STATE_DIR`,
    points `XDG_DATA_HOME` at a package-owned temp dir and pins both
    sidecar endpoints closed for every in-process test and re-exec'd
    child (it also sets their one-shot probe deadline to
    `testkit.ProbeBackstopTimeout`; see [Core principles](#core-principles)).
    Pass the harness's environment on (`ServeHarness.Env`,
    `WrittenSecrets.Env`) rather than building a new one, and in an
    in-process test call `WrittenSecrets.Setenv`. A new
    process-launching helper builds on `testkit.HermeticRecallEnv`, which
    sets all six pins (one that builds its environment from scratch adds
    them itself; `testkit.ClosedSidecarEnv()` supplies the two sidecar
    entries), and runs `testkit.CheckSidecarEnv` or
    `testkit.RequireSidecarEnv` on the child's final environment before
    starting it; a
    test that wants an environment-resolved state directory sets
    `RECALL_STATE_DIR` to its own temp dir explicitly, and one that
    wants a sidecar sets its variable to a fake's URL.
- **Fixtures and helpers go in `testkit/`,** not copy-pasted setup blocks.
  If two test files need the same setup, promote it to a testkit helper.
- **Temp dirs must not leak.** Every `os.MkdirTemp` needs an owner that removes
  it (`t.Cleanup`, a package `TestMain` after `m.Run()`, or `defer`); for
  `sync.Once`-style build artifacts, use the testkit stable-build-dir helpers
  (`testkit.StableBuildDir` / `testkit.EnsureProcessArtifact`, which gives
  each process its own instance and never waits on another process, or the
  lock-free content-addressed variant for artifacts built purely from
  constant in-repo source) instead of a fresh random dir per run. Never share
  one artifact copy across processes behind a lock held for the process's
  lifetime. Note the stable dir's cache base is fixed at `testkit` package
  init, so a test that swaps `$HOME`/`$XDG_CACHE_HOME` does not redirect it.
  An owner does not run when the process is killed or a `go test -timeout`
  panic ends it, so every test process also runs in a private temp dir
  from `testkit/proctmp` that the next recall test process reaps. A test
  package whose tests do not import `testkit` adds
  `_ "github.com/gabemahoney/recall/testkit/proctmp"` to the imports of one
  `_test.go` file with no `//go:build` line. Only test code links
  `proctmp`: a non-test package that imports `testkit` must not be linked,
  directly or through another package, by any program (`package main`).
  The guard tests in `testkit/proctmp_coverage_test.go` enforce both.
  Anything that must outlive the process goes under `proctmp.Base()`,
  never `os.TempDir()`. A test that binds a unix socket in a temp dir keeps
  that dir's path short (`prepareShortStateDir` in
  `test/acceptance/mcp_stale_socket_test.go`). Why (no `$TMPDIR` reaper),
  how `proctmp` works, the full guard rules, and the rest of the rules
  (eval-output retention, `/tmp` scratch hygiene, never sweeping
  `$TMPDIR/recall-tmp`, and the pre-flight disk check before long suites)
  live in
  [engineering-best-practices.md — Test artifact & disk hygiene](../architecture/engineering-best-practices.md#test-artifact--disk-hygiene).
- **A spawned long-lived process dies with the test process.** A helper
  that starts a `recall serve` or another process meant to outlive one call
  sets `SysProcAttr.Pdeathsig` to `SIGKILL` (as `testkit.StartServe` does).
  A `recall mcp-stdio` bridge is one: it exits only when its stdin closes,
  never because serve is unreachable (`spawnBridgeCapturingStderr` in
  `test/acceptance/mcp_stdio_test.go` sets it).
  A `go test` timeout exits without running `t.Cleanup`, so without it the
  child keeps running after the test binary is gone.
- **A file a test writes and then executes is written with
  `testkit.WriteExecutable`.** That covers every stand-in binary or script
  a test or test helper writes and then runs, or hands to a process that
  runs it (`InstallFixture.PlaceOldBinary`, `NewRespawnLoopKit`,
  `writeStandIn` in `testkit/refusalrunner_test.go`); never a plain
  `os.WriteFile`. Why: a process that a parallel test forks while the
  write descriptor is open holds a copy of it until that child execs, and
  exec of a file still open for writing fails with ETXTBSY ("text file
  busy", golang/go#22315). `WriteExecutable` opens, writes and closes the
  file while holding `syscall.ForkLock` for reading, which keeps every
  fork in the test process out of that window. Two kinds of code cannot
  import `testkit`: non-test code a program links, since no program may
  link `testkit`, and in-package tests of a package that `testkit` itself
  imports, which would be an import cycle. Such code holds
  `syscall.ForkLock.RLock` around its own write the same way
  (`writeExecutable` in `test/eval/harness/wrapper.go`, which the eval
  programs link). Retrying an exec on ETXTBSY is a fallback only, never
  the fix. An in-package test of a package `testkit` imports
  (`internal/llm`, `internal/embed/tei`) that needs a closed port (next
  rule) calls `closedport.Reserve` from `testkit/closedport`, a package
  that imports only the standard library and that
  `testkit.ReserveClosedPort` calls (`unreachableClient` in
  `internal/llm/client_test.go`).
- **A subprocess's port comes from its band, and the subprocess is ready
  only once it holds the port.** Start serve through `testkit.StartServe`
  (or `startReadyServe` in `test/acceptance/`): it picks the port, waits
  for serve to own it and launches again on a fresh port if serve loses
  it. A test that launches serve itself picks the port with
  `testkit.PickServePort`, and one that writes a supervised child's port
  uses `testkit.PickSupervisorPort` (or
  `testkit.WithSupervisorFreePorts`). Never use `testkit.PickFreePort` or
  any other bind-`:0`-then-close helper for a port a subprocess will
  bind: a port in the kernel's ephemeral range can go to any `:0`
  listener or outgoing connection before the subprocess binds it. The
  two pickers draw from separate bands below that range, save in the
  fallback the `testkit/port_bands.go` header describes, and each pick
  reserves its port for the life of the test process, so no other recall
  test process's picker returns it. A pick whose reservation cannot be
  made (unix sockets blocked, no free descriptor) fails and names the
  cause. A process that does not reserve (one that is not a recall test
  process, or a test binary built from a testkit without the
  reservation) can still bind a banded port by number, so a harness
  probes the port only while the subprocess holds its listener there
  (`testkit.WaitPortOwned`; drainrun gates on the same socket-table
  read, `supervise.LoopbackListeners` and `supervise.ListenersOwnedBy`),
  never with a probe that accepts any answer. A socket bound to the port
  without listening shows in no socket-table read yet still refuses
  serve's bind, and serve reports the refusal only as it exits, which
  load can push past the readiness deadline. So a harness stops a serve
  whose readiness failed with `SIGTERM` and a bounded wait for its exit,
  never a bare kill, and only then judges from its output whether the
  port was lost (`testkit.ServePortLost`). A test that dials a port
  nothing must answer on (a refused-dial check, a bridge whose upstream
  is down) takes it from `testkit.ReserveClosedPort` (`closedport.Reserve`
  where `testkit` cannot be imported; see the previous rule), never from
  a bind-`:0`-then-close helper, whose port the next `:0` listener or
  outgoing connection on the host can take before the dial. It holds a
  socket bound on `127.0.0.1` without listening until the test ends, so
  every dial is refused, and no other bind on `127.0.0.1` or a wildcard
  address, by number or on `:0`, and no outgoing connection can take the
  port. A bind on another loopback address (`127.0.0.2`, `::1`) can
  share the port, but a dial to `127.0.0.1` never reaches it. Reserve it
  before starting anything that dials it, so their cleanups run while it
  is still held. `PickFreePort` is only for a port number a test must
  supply that nothing binds or dials. A test that needs a port occupied
  binds `127.0.0.1:0` itself and holds the listener (for a running
  sidecar's own port, see the next rule). The headers of
  `testkit/port_ownership.go` and `testkit/port_bands.go` explain the
  race and the band layout with its reservation, and the
  `testkit/closedport` package doc explains the closed port. The
  supervisor applies the same ownership rule to its own children
  ([supervisor.md — Readiness and port ownership](../architecture/supervisor.md#5-readiness-and-port-ownership)).
- **A supervisor test counts only the launch attempts that reached the
  step it checks.** A sidecar's `ConsecutiveFailures` also counts a
  launch held back because another process holds the sidecar's port, and
  that attempt ends before device placement: it logs no `device_mode`
  line, asks no device resolver and takes no listing
  ([supervisor.md — Sidecar children](../architecture/supervisor.md#16-sidecar-children)).
  A process that does not reserve band ports can still take a picked
  supervisor port (see above), and a sidecar's port is free whenever the
  sidecar is down, so any supervisor test can meet such a refusal. A
  test that asserts a per-attempt effect (a log line, a resolver call, a
  listing) n times therefore never waits on `ConsecutiveFailures >= n`
  alone. It waits on
  the effect's own count (`SupervisorHarness.WaitNvidiaSMICalls`), or on
  `ConsecutiveFailures` less the refusals the supervisor log records:
  `waitNotStarted` (`internal/supervise/device_test.go`) for an
  in-process supervisor, `supWaitSidecarFailures`
  (`internal/supervise/supervisor_test.go`) for a `SupervisorHarness`.
  Both count refusals with `supPortRefusals`, read the state before the
  log, and never accept a `port_conflict` record, whose refusal may not
  be logged yet. An exact assertion on a sidecar's failures counts the
  same way: `ConsecutiveFailures` less the refusals equals the failures
  the test caused, and the expected backoff delay is
  `DefaultRestartPolicy.Delay` of the whole `ConsecutiveFailures`, since
  a refusal lengthens the delay like any failure
  (`TestSupervisorRelaunchesKilledSidecarLeavingServe`). A refused first
  launch also makes the next launch a counted relaunch, and its failure
  stays in `ConsecutiveFailures` after the sidecar is ready
  ([supervisor.md — Restart policy and child states](../architecture/supervisor.md#6-restart-policy-and-child-states)).
  So a test measures `RestartsLastHour` and the first relaunch's delay
  from the `WaitAllRunning` record, never from zero: it asserts
  `RestartsLastHour` deltas, and `supRequireFirstRelaunchLogged` takes
  the running record and expects
  `DefaultRestartPolicy.Delay(running.ConsecutiveFailures+1)`. A case that
  holds the port shows the count skips the refusals. To have the first
  launches refused, the test binds `127.0.0.1:0` and configures that
  port (`TestSupervisorRun_ChunkerNeverLaunchedWithoutDevice`). To have
  the relaunch after a kill refused, the test holds the port from before
  the kill, while the sidecar still runs, by listening on
  `127.0.0.2:<port>` beside the sidecar's `127.0.0.1` listener
  (`restartHoldPort` in `internal/supervise/sidecar_restart_test.go`).
  The `127.0.0.1:0` advice cannot serve here: the port is fixed and the
  sidecar holds it on `127.0.0.1`. The bind succeeds because every
  `127.x` address is loopback on Linux and the fake listens on
  `127.0.0.1`, not a wildcard. The check before a launch counts a
  listener on any address (`supervise.PortListening`), while readiness
  counts only one `127.0.0.1` reaches, so the relaunch is refused and
  the running sidecar stays ready until the kill. To have only a
  harness's first launch refused, the test starts it with
  `restartStartAll` (same file): it holds the port the same way from
  before `StartSupervisor` until the `port_conflict` record, then
  releases it and waits for `WaitAllRunning`, taking fresh ports if
  another process already holds the picked one.
- **A database opened by hand sets `busy_timeout` first.** Test code
  that opens recall's database with its own DSN rather than `store.Open`
  (such as `rawOpenMigratedTo` in `internal/store/schema_test.go` or
  `seedInstallDatabaseAtVersion` in `testkit/install_fixture.go`) adds
  `busy_timeout` as its first `_pragma`, before `journal_mode` or any
  other, as `store.Open` and the read-only open do. The pragmas run in
  DSN order on every new connection, and one that reads the database
  before `busy_timeout` is set fails at once on a lock another
  connection or process holds, instead of waiting for it.
- **Acceptance tests run in parallel.** Every untagged top-level test in
  `test/acceptance/` calls `t.Parallel()` first. Each test runs its own
  serve, CLI children and state directory, so tests overlap safely. A test
  stays serial only for one of these reasons, stated in its doc comment:
  - it calls `t.Setenv`, which panics in a parallel test;
  - a port it handed a subprocess (picked for it, or freed when it
    exited) must stay unbound or refuse connections. The pick keeps the
    port reserved until the test process exits, neither picker returns it
    again, and outside the fallback the `testkit/port_bands.go` header
    describes it lies below the kernel's ephemeral range. What can still
    take it is a process that does not reserve band ports, binding it by
    number, or, in that fallback, where the bands can lie inside the
    host's ephemeral range, a `:0` listener or outgoing connection the
    kernel hands it. A port no subprocess binds is no reason: the test
    reserves it with `testkit.ReserveClosedPort` (see above) and runs in
    parallel;
  - it has a tight timing window (a latency bound, catching a snapshot
    inside a batch) that parallel load can miss;
  - it closes an in-process listener and then dials it: a parallel test's
    forked child can hold the listener's descriptor until it execs, so the
    dial connects.

  The package's `TestMain` caps the default `-parallel` at 8
  (`capDefaultParallel`, `test/acceptance/parallel_cap_test.go`). Go's
  default is `GOMAXPROCS`, which follows the host's CPU count rather than
  the CPU quota the tests run under, and an uncapped run overloads the
  machine until CLI runs hit their own deadlines. An explicit `-parallel`
  flag is used as given.
- **A parallel subtest creates its own deadline.** Create a context
  deadline where the work it bounds runs: in a parallel subtest, right
  after `t.Parallel()`. Never create one in a parent and hand it to
  `t.Parallel()` subtests, and never use one after a `t.Run` whose
  subtests are parallel. Parallel subtests start only after the parent's
  body returns and then wait for a `-parallel` slot, and such a `t.Run`
  returns only once they have all run, so a deadline set before either
  wait runs down while nothing happens (`matrixContext` in
  `test/acceptance/visibility_matrix_test.go`).
  `TestParallelSubtests_TakeTheirOwnDeadlines`
  (`test/acceptance/parallel_deadlines_test.go`) scans the package's test
  source and fails when a function literal that calls `t.Parallel()` names
  a context declared outside it. It does not see a context reached
  through a closure the parent built, or one used after a `t.Run` whose
  subtests are parallel; review checks those.

### Topics

Topic tests (`recall topic ...` and the `recall_topic_*` tools; the design
is in [topics.md](../architecture/topics.md))
follow the rules below. The `topics.yaml` fixture family and the Topic
store query plans are covered by the bullets above; this section does not
repeat them.

- **Both surfaces go through the shared Topic runners.** Use `RunTopic` and
  `CheckTopicEquivalence` with `TopicRequest` and `SurfaceCaller`; build every
  argv/tool spelling from the shared operation/parameter tables. Reuse
  `RunCLITopicTable` for exact text and `RunMCPTopicRaw` for explicit wire
  spellings. The [testkit package documentation](../../testkit/doc.go)
  owns the runner, request-field, decoded-result and fixture API inventory.
  Assert exact write key sets, one ordered state outcome per supplied item
  (duplicates included), CLI text/JSON and MCP text/structured equality on
  HTTP and stdio. Use the shared key sets and state-only outcome builders;
  never infer a historical effect from a successful state result. The
  [public contract](../reference/topic-overview.md#topic-write-results-and-retries)
  is the result oracle.
- **Retries use the shared six-write cases and observed commit phases.**
  Reuse the cases and owned controls documented in
  [testkit](../../testkit/doc.go), parameterizing the operation, failure phase,
  failed-attempt count and intervening change. Every initial case must change
  live state. Extend the bridge's `dyingUpstream`/`callOnce` coverage in
  `cmd/recall/mcpstdio_retry_test.go`; real process cases reuse
  `spawnBridgeDeclaring`, `startRecordingProxy` and `StartServe` in acceptance.
  Observe a selected `visible_commit` boundary before killing serve: before
  commit must leave the original state; after commit must show the expected
  durable state before the reply. Transport loss alone proves neither phase,
  and `state_confirmation` cannot prove a mutation commit. Require two
  upstream attempts with unchanged actual arguments and caller declaration;
  two failures return unavailable with no third attempt. Ordinary tool
  refusals and caller cancellation get one attempt. Keep request-end
  cancellation tests for all six writes, with reads outside the cancellation
  set. These controls are disabled in timing/lock measurements.
- **Current-state results need independent state checks.** Cover unchanged
  repeats without extra values, key changes, usage charges or embedding work;
  current-key deletion/recreation/reassignment and intervening reassertion;
  owner/admin isolation, alias conflicts and last-key refusals; per-input
  missing-target `not_set`, last-value deletion and repeated removal of the
  addressing alias. Verify exact durable data, key order and usage before a
  repeat can repair a broken first commit. Preserve independent usage/effect
  checks for queued waiters and compare concurrent results plus final state
  with valid complete serial orders. Merge confirmation covers a retained
  deferred relationship, immediate inline source retirement and deferred
  cleanup, with missing/reassigned keys resolved in current state. Reuse
  held cleanup, bounded waits and `CheckTopicConsistency`.
- **Preserve MCP argument bytes before transport.** `RunMCPTopic` and
  `StartTopicMCPCall` use the shared encoder in `testkit/topic_raw_args.go`
  to preserve string and array bytes, parameter types and absent versus
  empty fields. Ordinary JSON string encoding repairs invalid UTF-8 before
  the server can validate it. Literal U+FFFD remains valid UTF-8.
  `RunMCPTopicRaw` sends exact argument JSON for explicit wire spellings,
  such as a lone surrogate escape; the raw builders in the same file
  assemble those escapes with the shared escape helper.
- **Other runners.** `RunCLITopicHelp` reads a command's `--help` (compare
  it with the tool description), `RunCLITopicTable` returns the table a person reads and
  `ParseTopicUsageTable` parses it, and `TopicToolSchema` reads the
  advertised input schema.
- **Raw remove and delete payloads.** `testkit/topic_accept_remove.go` maps
  each raw remove and delete payload to its equivalent CLI request
  (`TopicRawRemoveCLIRequests`, `TopicRawDeleteCLIRequests`), with the decoded
  bytes written out by hand; the raw cases themselves are in
  `testkit/topic_raw_args.go`.
- **Search through the same runners.** `TopicOperations` has a row for search
  (`TopicOpSearch`, tool `recall_topic_search`). `TopicRequest.Text` and `Mode`
  (`TopicTextArg`, `TopicModeArg`) carry `text` and `mode`; search's `text` is the
  CLI's one positional and its `key` is `--key`, which `TopicParamSpelling.CLIFor`
  and `TopicFlagFor` spell, so build argv from them as for any operation. A
  success decodes into `TopicResult.Search`; `TopicPages` and `TopicPageItems`
  walk a search chain like any read (an item is `TopicSearchItem`: display key,
  value and the score at full precision), and `TopicSearchValues`,
  `TopicSearchHits` and `TopicSearchHitItem` read a page.
- **Raw search payloads and the search helpers.** `testkit/topic_accept_search.go`
  holds `TopicRawArgsSearch` and `TopicRawSearchCases` (the raw `text` bytes and
  what core must make of each), `TopicRawSearchCLIRequests` (each case's
  equivalent CLI request, with the decoded bytes written out by hand), the
  message-corpus item of the separation test (`TopicSearchSeparationScript`) and
  the shared words `TopicStoreValueWord` and `TopicAddValueSharedWord`, which let
  a lexical search find the values the add and bulk fixtures write.
- **Roster and matrix.** Each `testkit.CallerRosterEntry` carries its Topic
  expectation per deployment state (`TopicExpectation`, over
  `TopicDeploymentStates`: open, enforced, disabled, `visibility.yaml`
  missing, config error, unresolved), computed from fixture constants, so a
  test compares a row's outcome with the roster, never with a literal.
  `MatrixDeployment.Topic` runs a request on both surfaces and `TopicOn` on
  one, with roster callers and `Admin`. Read and write identity matrices
  retain the full enforced roster. Other deployment states use
  `topicStateRoster` in
  [`topics_identity_test.go`](../../test/acceptance/topics_identity_test.go)
  to select representative caller classes, retaining each selected row's
  requests and tier assertions; config-error deployments use CLI only.
  Keep the complete search roster and visibility variants. All eleven
  operations are covered across shared and dedicated tests; admin read
  roster rows cover usage and search, with get/list/owners in dedicated tests.
  Repeated before/after owner-usage observers use served MCP when available,
  otherwise CLI. Mutations and dedicated usage parity still exercise both
  surfaces wherever served; retain every owner's side-effect comparison.
- **Semantic seeds use the production embedding text.**
  [`testkit/topic_vectors.go`](../../testkit/topic_vectors.go) supplies
  `TopicSemanticSeeds`, `TopicSemanticRecordedValues` and `TopicSemanticEmbedder`.
  Seed existing live values through `SeedTopicVectors` or
  `SeedTopicVectorsStateDir`, never hand-built vector text or a hand-written
  embedding-state record. The helpers use `core.TopicEmbeddingText` with the
  exact visible keys and value bytes and the no-truncation context, then the
  store's recorded vector seeder. Shared liveness and visible placement resolve
  outstanding merged sources; the recorded write takes the survivor's key
  version. Test model setup uses the production reconciliation/normal-start
  writer. `TopicSemanticBulkValues` supplies the small deferred-purge population.
- **Read model and purge state through the helpers.**
  [`testkit/topic_state.go`](../../testkit/topic_state.go) holds `TopicCurrentModel`
  (read-only, no creation or migration) and `TopicAwaitingPurge` (compares the
  persisted count with an independent recomputation in one snapshot).
  [`testkit/topics_fixture.go`](../../testkit/topics_fixture.go) derives
  `TopicStoreRemoveVectorInlineValues`, `TopicStoreRemoveVectorDeferredValues`,
  `TopicStoreDeleteVectorInlineValues` and `TopicStoreDeleteVectorDeferredValues`
  from the row budget and inline vector limit for one current model and no
  listed models. Use these counts rather than hard-coded boundaries. Poll the
  state and transaction records under a deadline for deferred-purge tests;
  never repair a production operation's counter to make an assertion pass.
- **Listed-model boundaries come from `testkit/topics_fixture.go`.**
  `TopicListedModelBoundaries()` returns the one- and two-listed-model cases
  as `TopicListedModelBoundary`: `Models` gives the production switch order
  (last current, earlier models listed), and `InlineValues`, `DeferredValues`
  and `PurgeValues` give the hard-cap fixture boundaries. `PurgeValues` is
  not a promised operational batch size: cleanup uses the smaller
  [operating allowances](../architecture/topics-remove-cleanup.md#batches).
  `Values(deferred bool)`
  builds either the inline population or its first deferred neighbor for
  remove, delete and merge-collapse tests. The underlying counts are
  `TopicStoreOneListedInlineValues`, `TopicStoreOneListedDeferredValues`,
  `TopicStoreOneListedPurgeValues`, `TopicStoreTwoListedInlineValues`,
  `TopicStoreTwoListedDeferredValues` and `TopicStoreTwoListedPurgeValues`.
  They charge each value's possible current and listed vectors, including
  absent vectors, against the row budget and vector limits. Actual deletion
  records count only vectors that existed and were deleted.
- **Vector-pass tests prove partial-row durability at each commit.**
  `internal/store/topic_passes_test.go` owns store batch behavior. Use
  [`testkit/topic_pass_fixture.go`](../../testkit/topic_pass_fixture.go)'s
  `TopicPassRetainedModels`, `TopicPassRecordCases` and `TopicPassGuardRows`
  to reach the over-cap row through production model transitions. Close and
  reopen the real store after a partial commit; assert last-completed-row
  progress, no later-row processing before completion, exact actual deletes,
  atomic early/late obsolete-record clears and current-vector/live-read
  preservation at every boundary. The approved exception is in
  [topics-embedding.md](../architecture/topics-embedding.md#vector-pass-store-apis).
  Assert exact total deletions and per-batch bounds across variable prefixes,
  without assuming a fixed batch count or a full allowance. Cover large absent
  and sparse model lists, including a protected current-model key inside the obsolete keys'
  binary range. Pin the bounded indexed existing-key enumeration and its
  membership filter; absent models must not cause a per-model SQL probe
  sequence. Exercise an expired monotonic work guard through the test seam,
  with the spacing clock held fixed: a batch must still make an actual
  deletion or finish an entirely absent prefix before stopping. Use no real
  delay or latency assertion for that control-flow proof.
  `store.TestOnlyTopicVectorCountFromDir` counts one model's existing vectors;
  `store.TestOnlyTopicMissingVectorCountFromDir` counts rows recording absent
  derived keys in one snapshot, across owners and liveness states. Its single
  aggregate uses indexed exact-key lookups in the pinned sqlite-vec row-id
  mapping; a vector under another model does not satisfy the recorded model.
  It does not materialize embeddings or issue a WASM query per value.
  Both return counts only, open read-only, create or migrate nothing, and
  return zero for missing or pre-Topics
  databases. They are test support only, with no production callers.
- **Store KNN tests assert the selected form.**
  [`internal/store/topic_knn.go`](../../internal/store/topic_knn.go) exposes
  `TopicKNNPage.Form`, `TopicKNNPartitionOnly` and `TopicKNNInSet` for store
  verification. Assert the form as well as exact results for within-Topic,
  deferred-purge and deep reads; the form is not a public surface field.
- **Model lifecycle tests read and wait through `testkit/topic_state.go`.**
  `TopicEmbeddingSnapshot(tb, stateDir)` reads the complete
  `store.TopicEmbeddingState` through the read-only store accessor, including
  model list, note, phase/start numbers and both pass positions. It creates
  or migrates nothing. `WaitTopicEmbeddingState(tb, stateDir, condition,
  accepts)` polls that snapshot under `TopicPauseWaitDeadline` and returns
  the accepted state; the named condition and last complete snapshot identify
  a timeout. Diagnostics render pass positions numerically or as `NULL`,
  with elapsed time, the first observation, bounded recent ten-second samples
  and the latest read, so cursor movement and resets remain visible.
  `TopicCurrentModel` is the narrower read when only the model
  matters. Store tests can use `Store.ReadTopicEmbeddingState` directly.
  `WaitTopicMessageUpgrade(tb, stateDir, model)` waits under the shared
  deadline for durable message-upgrade entry with the requested target model,
  waiting message work and the matching Topic message-upgrade phase. Use it
  before assertions that require an active upgrade: HTTP readiness alone
  does not establish that entry, and a drained upgrade cannot satisfy it.
- **Pass observations use the shared read-only helpers.** The same snapshot
  carries `DeletionPassProgress` and `StalePassProgress`: NULL means no row
  completed, otherwise the value number is the last fully completed row,
  including after a partial-row commit. `TopicVectorCount(tb, stateDir,
  model)` counts existing vectors of one model across owners;
  `TopicMissingVectorCount(tb, stateDir)` counts value rows recording an
  absent derived vector. They call the store's read-only readers, create or
  migrate nothing and retain no transaction between observations.
  `WaitTopicPassesDone(tb, stateDir)` polls the existing snapshot under the
  three-minute `TopicPassServedUpgradeWait` backstop until **both** the model
  list is empty and the stale note is clear. Small vector batches and global
  recorded-end spacing can require longer than the generic 30-second
  `TopicPauseWaitDeadline`, even with fake models. Generic condition and
  embedding-state waits retain that 30-second backstop. Pass timeout
  diagnostics include the same complete state and numeric cursor history.
- **Pass tests reach state through real writes and wait on evidence.** Seed
  earlier-model and stale vectors only through the `TestOnly` vector-seeding
  entry points described below. Reach model state through
  `Store.RecordTopicModelAtNormalStart`, `RecordTopicModelAtUpgradeStart`,
  `StartTopicReembedPhase`, then `EndTopicReembedPhase` with the recorded
  phase number; these real transitions make passes eligible or discard
  progress. Step the worker and store clocks, block on observable signals or
  poll state under a deadline, never
  sleep for an assumed completion. Use the per-test transaction-record hook
  for the strict read, row, vector and shared spacing bounds. A productive
  partial batch can have `RowsCovered == 0`; the loop must continue on
  `DidWork`, without an idle wait or progress advance past that row.
  Charge every prefetched value row in `ValueRowsRead`, including rows read
  again after the work guard leaves them unfinished or unprocessed. Durable
  progress and exact vector totals prove coverage; raw read totals need not
  equal the distinct population. The operating budgets and monotonic guards
  are specified once in the [store contract](../architecture/topics-embedding.md#vector-pass-store-apis).
  Test homes separate the proofs: `internal/store/topic_passes_test.go`
  owns per-batch effects, partial-row durability and KNN form;
  `internal/worker/topic_passes_test.go` owns scheduling, holds, restart and
  reset, embed/cleanup races, logs and stop;
  `internal/serve/runtime_topic_passes_test.go` owns runtime wiring;
  `test/acceptance/topics_passes_test.go` owns the served upgrade and
  confirmed mid-pass kill/restart. The dedicated worker home instead of
  `topic_embed_test.go` and the served home instead of `topics_upgrade_test.go`
  keep the tests beside the behavior they exercise. For the served case,
  `SeedTopicPassUpgrade` in `testkit/topic_pass_fixture.go` seeds two owners'
  recorded model-A vectors before the first serve using production embedding
  text. `TopicPassServedValuesPerOwner` derives the multibatch population
  from `store.TopicVectorCap`; `TopicPassServedUpgradeWait` is a wall-clock
  backstop for spaced processing, never a latency assertion. Confirm an
  unfinished committed prefix before killing, keep `RECALL_TOPIC_TX_LOG`
  in every child, compare searches through `RunTopic` and
  `CheckTopicEquivalence`, then require obsolete-vector and missing-record
  counts of zero. Log remaining obsolete vectors before restart, elapsed
  restart-to-completion time, removed and remaining counts, measured rate and
  committed resumed batches; startup readiness overlaps pass processing.
  Vector-row counts prove deletion; they do not prove chunk reclamation or
  file-size reduction.
- **The served pass restart regression asserts worker holds by explicit request.**
  `TestTopicsPasses_UpgradeKillAndNormalRestart` is the narrow untagged
  exception to observational transaction holds: require at least one
  `worker_write` record and apply `CheckTopicTxHolds` to those records alone,
  enforcing the 250 ms `TopicHoldLimit`. Log the slowest worker and other
  transaction records with numeric accounting and statements. Other kinds
  retain ordinary hold reporting. This fake-model workload does not establish
  compliance under the full real-model release load.
- **Worker lock regressions also need deterministic work and boundary checks.**
  `TestTopicVectorSpace_BoundedColdBatchPageReads` in
  `internal/store/vec_test.go` inserts near a vector chunk's last slots through
  two separately held cold pooled connections. It bounds SQLite cache misses
  from the chunk size and page size, so a fast host cannot hide repeated
  overflow-page reads. Keep automatic checkpoints disabled in that fixture to
  isolate insert work. `internal/store/topic_checkpoint_test.go` checks the
  original checkpoint threshold and one-connection observer reentry after
  commit, rollback, early spacing exit and cancellation, plus panic cleanup,
  disabled checkpoints and an ordinary non-worker transaction. Its controlled
  VFS blocks real checkpoint sync while another connection commits a write;
  require the transaction record's end to precede sync and the observer to
  run after cleanup. Its injected sync failure must preserve the committed
  applied/discarded counts, vector and single failure charge after reopening,
  while emitting one fixed diagnostic without private inputs or storage error
  text. Ordinary exits, including cancellation that discards a connection,
  must emit no maintenance warning. Use synchronization and bounded contexts
  rather than adding a latency assertion. These checks establish cache work and the
  checkpoint boundary; they do not prove the wall-clock hold ceiling under
  arbitrary host scheduling. The metric's scope is in
  [the transaction record](../architecture/topics-bounds.md#13-the-row-budget).
- **Reach model state through production transitions.** Use normal-start,
  upgrade-start, phase-start and abandonment paths for records they can
  produce. `Store.TestOnlySeedTopicEmbeddingState(ctx, state)` is only for
  starting records those paths cannot produce, such as pass progress or a
  former model already removed from the list. It replaces the whole singleton
  in one seeding transaction, rejects a listed current model, and leaves
  values and vectors untouched. Take progress positions from
  `TopicModelDeletionProgress` and `TopicModelStaleProgress` in
  `testkit/topic_model_fixture.go`; never hand-write state-record SQL.
- **Use shared data fixtures to prove model bookkeeping touches no data.**
  `SeedTopicModelData(tb, s)` in `testkit/topic_model_fixture.go` seeds a
  live value and its lexical documents, a recorded model A vector and an
  unrecorded model B vector; it leaves embedding state to the caller.
  `ReadTopicDataSnapshot(tb, s)` in `testkit/topic_data_snapshot.go` captures
  exact logical Topic data, per-owner indexes, value metadata and vector
  bytes, excluding embedding state. Compare before and after bookkeeping
  with writers stopped; it is not a single concurrent read snapshot.
  For startup business-data comparisons, use
  `ReadTopicStartupDataSnapshot(tb, s)` instead: it preserves all value
  identity, content, hash, placement, liveness and staging columns, the other
  logical tables, and every per-owner FTS row's rowid and content. It excludes
  only the eight value embedding-outcome/vector metadata columns,
  `topic_vectors` and `topic_batch_spacing`, which background embedding may
  change before HTTP readiness. Read it with writers stopped too; use the
  exact helper whenever embedding outcomes or vectors are part of the
  invariant.
- **Three named upgrade models come from `testkit/upgrade_embedder.go`.**
  Use `UpgradeFakeModelIDAlpha`, `UpgradeFakeModelIDBeta` and
  `UpgradeFakeModelIDGamma`, with their corresponding `UpgradeFakeSeedAlpha`,
  `UpgradeFakeSeedBeta` and `UpgradeFakeSeedGamma`, for upgrade, superseding
  and return-to-earlier-model cases. The Gamma pair supplies a third model
  without a local model ID or seed literal.
  `UpgradeFakeInputFailure(marker, charged)` injects a whole-input refusal
  when `charged` is false or charged failures when true.
  `(*UpgradeFakeEmbedder).ReleaseInjection()` clears that injection without
  changing model identity. Reach failed-value upgrade cases through actual
  worker outcomes with these controls, never hand-written failed rows.
- **Drive Topic upgrade tests through a real message upgrade.** Follow
  `TestTopicsEmbedding_UpgradeResumeFlipAndCancel` in
  [`topics_embedding_test.go`](../../test/acceptance/topics_embedding_test.go):
  start `StartStatusDeployment` with `MatrixOptions.NoStart`, seed the small
  message corpus with `SeedUpgradeCorpus`, and use the two-model fake's named
  models and basis seeds. `WithConfigModel` and the deployment's fake-model
  environment must agree on each start. Seed earlier-model Topic vectors
  through `SeedTopicVectorsStateDir`; the compact mixed-model ranking fixture
  `SeedTopicUpgradeRanking(tb, stateDir, owner)` in
  `testkit/topic_model_fixture.go` supplies one incoming candidate, an
  old-model lexical candidate and a nearer unrecorded old-model vector.
  `TopicUpgradeNotYetSearchable` is its expected missing-current-vector count,
  and `TopicUpgradeMessageCount(tb, stateDir)` reads the message-only upgrade
  total independently of Topic values. Hold the engine before its flip with
  `upgrade.PauseBeforeFlipEnvVar`, then read `TopicEmbeddingSnapshot` and poll
  with `WaitTopicEmbeddingState` or `WaitTopicCondition` for durable progress.
  Resume with the incoming model, release the hold to observe the flip, or
  restart with the old model to exercise cancellation. Compare CLI and MCP
  operations with `RunTopic` and `CheckTopicEquivalence`, including semantic
  and hybrid ranks, missing-vector counts and message-only status/reasons.
  Poll observable state rather than sleeping. New and pending values drain
  through the worker during the upgrade; existing backlog members wait for
  the Topic phase. No test expects a Topic phase after a cancelled upgrade
  or a reverted resume; routing back to the active model cancels.
- **Embedder-down rows extend one operation table.**
  [`test/acceptance/topics_embedding_test.go`](../../test/acceptance/topics_embedding_test.go)
  covers all eleven operations on both surfaces, semantic/hybrid refusals
  despite a lexical match, and recovery. Keep the no-resolved-embedder binary
  case with explicit model config and no Topic reconciliation, alongside
  outage and one-shot no-current-model cases; one does not stand in for another.
- **Query-log rows use `testkit/querylog.go`.** `ReadQueryLog` and
  `ReadQueryLogStateDir` return `QueryLogEntry.Operation` and
  `TopicParamsJSON` as nullable strings: both are SQL NULL on message rows.
  `DecodeTopicLogParams` decodes the allowlisted `TopicLogParams`, preserving
  absent versus explicitly empty strings and alias lists; use
  `EncodeTopicLogParams` for expected JSON. `CountTopicQueryLog` and
  `CountTopicQueryLogStateDir` count the whole companion table, so atomicity
  checks detect orphan rows as well as missing companions.
  `BreakTopicQueryLog` / `RestoreTopicQueryLog` force and recover a real
  companion-write failure; `DBFault` tests availability, not a failed log
  insert. `QueryLogForeignKeys` and `TopicParamsStorageClass` check the
  restored references and TEXT storage without copying SQL into tests.
  `TopicLogMarker`, `TopicLoggingSuccessScript` and
  `TopicLoggingBaseRequest` in `testkit/topics_fixture.go` build runtime
  markers and shared calls. Assert row pairs, NULLs, no `query_results`,
  unchanged outcomes and privacy-safe diagnostics using these helpers. The
  logging design is
  [topics-bindings.md §24](../architecture/topics-bindings.md#24-query-logging).
- **Paged reads (get, list, owners) go through the paging helpers.**
  `TopicRequest` carries `K`, `MaxTotal` and `Cursor` as pointers (build them
  with `TopicKArg`, `TopicMaxTotalArg` and `TopicCursorArg`), so an absent
  paging parameter differs from an explicit or empty one. A successful read's
  `TopicResult` decodes into `Get`, `List` or `Owners`; read a page through
  `NextCursor`, `TopicPageMeta` (`has_more`, `more_beyond_budget`) and
  `TopicPageItems`, or a whole chain through `TopicChainItems`, and render an
  expected row with `TopicListItem` or `TopicOwnerItem`, never a literal.
  `MatrixDeployment.TopicPages` runs a read and replays each cursor (a request
  holding only the cursor, with the same declaration) until a page has none,
  on one surface or alternating between surfaces, so a hand-off test compares
  a chain with no loop of its own. Compare each page's two surfaces with
  `CheckTopicEquivalence`.
- **Read populations come from `testkit/topic_read_fixture.go`.** Its sizes
  derive from core's `DefaultK` and `MaxK` (`TopicReadChainSize`,
  `TopicReadLargeSize`, `TopicReadBudget`); `TopicReadSmallSize` supplies the
  minimal control population. `MatrixDeployment.SeedTopics`
  writes a population through core add as admin before serve starts, so a
  test holds no count of its own. `TopicReadPagePopulation` supplies only
  the population an operation reads: get uses one owner's one Topic with
  many values, list one owner's many Topics, and owners many real owners
  with Topics. Largest-page cases start these fixtures sequentially and
  retain the `MaxK`/`MaxK+1` checks and complete second page on both surfaces.
  The file's header comment lists each helper.
- **Seed usage with the usage-only owner seed.** `SeedTopicUsage`,
  `SeedTopicUsageStateDir` and `SeedTopicUsageOwners`
  (`testkit/topic_usage_seed.go`) give each fixture owner a distinct figure
  set (`TopicUsageSeeds`: bot A, bot B and the accepted human), so reading
  its own record differs from reading another's. The seed writes the
  owner record's counters alone. Seed a served deployment through the
  state-directory form, after serve started.
- **The availability fixture is a connector deployment.** Start it with
  `testkit.StartStatusDeployment`, never `testkit.Load`, which is open
  mode, where every Topic call is refused. The chunker is down by default.
  Call `MatrixDeployment.SeedUpgrade` after serve has started, since a row
  present at start is cancelled. Run `recall query` as an accepted caller
  or admin: in a connector deployment the caller gate runs before the
  availability gate.
- **Fixed choices.** Owners are the named fixture owners above and the
  placeholder roster; refused callers are the roster's not-recognized
  entries and an undeclared caller; deployments are the states of
  `TopicDeploymentStates`; the database probe going down is tested where a
  fault can be injected (serve's closure and the store), because the real
  binary has no seam for it; a test that reads the invocation log starts
  its deployment with `MatrixOptions.QueryLog`; every call and wait runs
  under a bounded context.
- **No literals outside `testkit/`.** No Topic key, alias,
  value, owner, size or limit literal in a test file: take them from the
  testkit constants and generators, and use `testkit.TopicsConfig*` for
  `topics.yaml`. Run-time values (an owner or flag name to prove an
  absence from a log) come from a generator, never a constant. No inline
  YAML or JSON. Waits poll an observable state under a deadline, never a
  fixed sleep. A visibility-settings test keeps `human_callers` fixed,
  since changing it changes who is accepted.
- **Keep Topic fixtures apart** from `testkit/topic_summary_fixture.go`: a
  Topic is unrelated to a chunk's `topic_summary`.
- **Store tests seed through the `TestOnly` entry points.**
  `Store.TestOnlySeedTopicValues` seeds values into a Topic, creating the
  owner and Topic records as the production writers do;
  `TestOnlySeedTopicVectors` writes vectors and records them on their value
  rows, `TestOnlySeedUnrecordedTopicVectors` writes them and leaves the
  value rows unchanged (replaced-model and stale vectors), and
  `TestOnlyReseedTopicVectors` replaces a value's vector (churn). They are
  test-only: no production code calls them.
  `TestOnlySeedTopicKeyVersion` draws a new version from the shared monotonic
  counter for an existing Topic without changing keys, key documents, values
  or usage. It is test-only, with no production caller, and proves
  key-version conditions without a real key change. Forms and limits are in the
  doc comment of `internal/store/topic_seed.go`.
- **Embedding work selection and outcome writes belong to the store tests.**
  `internal/store/topics_test.go` covers order and eligibility, conditional
  writes, replacement, outcome records and durable retry times. Worker-loop
  tests belong in `internal/worker`; the store tests use no loop or embedder
  and do not repeat the worker's input/text-byte batch limits. Seed
  key-version guard cases with `TestOnlySeedTopicKeyVersion`; races with real
  key changes belong with those operations' tests. Named counts, retry goldens
  and the performance allowance come from `testkit/topic_embed_fixture.go`.
  Step the store clock for retry due times, including exclusion immediately
  before due and eligibility at due; reopen to prove durability.
- **Key-change fixtures and score twins share one catalogue.**
  `TopicKeyChangeAliases` in `testkit/topics_fixture.go` gives the successive
  alias sequence; `TopicKeyChangeRefusedAlias` adds the fake's refusal marker
  through a key without altering the previously accepted value text.
  `TopicKeyChangePopulation` derives a population one above the worker input
  cap, leaving awaiting values after the first batch. Distinctive keys and the
  refusal alias are registered in `AllTopicFixtureLiterals`.
  `TopicScoreTwin` in `testkit/topic_score_twin.go` creates the same ordered,
  written keys and values under a fresh second owner using admin writes, then
  runs semantic admin searches through both CLI and MCP and checks surface
  equivalence. With the deterministic fake, compare its exact per-value score
  maps for the changed owner and the fresh owner to prove final-key coalescing;
  both owners must contain only the supplied values at that key.
- **Drive the Topic embed worker with shared fixtures and observable waits.**
  `TopicWorkerBounds` in `testkit/topics_fixture.go` supplies populations at
  and across the input and text-byte bounds, including maximum legal texts.
  `TopicWorkerFailureValues` supplies ordinary batch mates around refusal or
  charged-failure markers; `TopicWorkerInputLimit` and
  `TopicWorkerOverLimitValue` supply whole-input limit cases;
  `TopicWorkerOverLimitLexicalValue` keeps a failed HTTP input in hybrid's
  lexical leg while its ordinary batch mates gain semantic vectors. In
  `testkit/embed_gate.go`, `GateTopicInputViolations` checks the input cap on
  both Topic work and backlog in-process or decoded records. Run it explicitly
  through `CheckGate` in
  addition to the five fairness checks in `GateTopicChecks`; worker tests
  prove the text-byte cap separately. Keep Topic progress assertions
  beside message wait-bound checks: rule 3's hold must prevent starvation,
  and concurrent actual no-op item producers must open no stretches.
  Assert that each gate handle completes when the embed returns, before a
  probe or outcome write, including cancellation and panic paths.

  `TopicEmbeddingCounts` in `testkit/topic_state.go` reads the existing exact
  admin `Pending`, `Failed`, `AwaitingReembed` and optional `ReembedPhase`
  figures through the public store API read-only, without copied SQL or
  membership predicates.
  `WaitTopicEmbeddingCounts` polls a named predicate with last-count timeout
  diagnostics, including phase figures; `WaitTopicEmbedded` waits for zero
  pending and zero failed, which does not prove stale-key or upgrade backlog
  drain. `WaitTopicReembedded` requires a present phase with zero awaiting,
  pending, failed and awaiting-re-embedding counts; an absent phase never
  means an empty backlog. `WaitTopicAwaitingDrained(tb, h, caller)` polls
  `awaiting_reembed` through the caller's public status block; an owner waits
  only for its own drain, while admin observes the total. Use it for key-change
  completion, including served isolation, rather than a pending-only wait.
  Hold stale-key assertions with the existing fake pause, then release and
  drain the intended caller. Wait through these helpers, status or the gate
  record under a deadline, never a fixed sleep.
  Use drained expected memberships and figures in served tests, including
  isolation, logging and privacy tests; do not seed duplicate vectors over
  worker-produced state.

  Retry and backoff tests run in process: step the store `Clock` for durable
  retry due times and the worker `Clock` for the 100 ms-to-5-second outage
  re-probe backoff. `TopicEmbed.Round` runs one synchronous round and does
  not sleep for that probe backoff. The served phase retry exception is
  described below; demonstrate failed values with the fake's refusal marker,
  including `TopicKeyChangeRefusedAlias` for failed re-embedding. Prove that
  re-embedding later succeeds in process by clearing the injected refusal and
  stepping the store retry clock, never by waiting through real backoff.
  When pending is the subject, use the one-shot CLI with no serve running, a fake TEI outage,
  or `NewTopicEmbedPause` from `testkit/topic_embed_fixture.go`. Its `Env`,
  `Wait` and `Release` wrap the fake's existing pause controls and test-owned
  files, with cleanup releasing a held call. It adds no worker-pause seam.
  A clean-up hold does not hold embedding. Compare served semantic/hybrid
  pages only after the relevant drain; the message-separation check waits
  for actual worker vectors, and the isolation transcript waits before every
  semantic/hybrid step.
- **Phase processing uses the worker and store clocks in process.**
  `internal/worker/topic_embed_test.go` covers backlog batches, split calls
  retaining backlog rank, withdrawal on write wakes and polling, retries,
  restart and superseding starts. Selection eligibility, model/outcome/value
  order and due-time boundaries belong in `internal/store/topics_test.go`.
  Use `TopicEmbed.Round` for one processing round and `TopicEmbed.Check` for
  one synchronous phase check; `Check` never probes or embeds and is safe
  alongside a round. Step the worker clock for
  `worker.TopicReembedCheckInterval` (10 seconds), never wait that interval
  in a unit test. Lifecycle tests distinguish the independent checker timer
  from polling and outage-backoff timers, prove no early check, and prove it
  runs while gate admission, embedding, probes or availability block processing.
  Stop must join all loops before store close, with no later record or sleeper.

  `internal/worker/topic_backlog_measure_test.go` contains the opt-in
  `TestTopicEmbedBacklogFullShapeMeasurement` regression for backlog throughput.
  It uses seven owners at the default 25,000-value cap, 1 KiB values, actual
  old-model vectors and a fixed 660 ms fake embedder. Worker rounds, gate
  admission, vector replacement and spacing use real clocks; seeding is outside
  the measured windows. Both lexical directions of the model change are covered.
  Set `RECALL_TOPIC_BACKLOG_MEASURE=windows` for eight-batch samples at seeded
  early, middle and late progress; these samples preserve all 175,000 value
  rows and old-model vectors, but do not demonstrate a complete drain.
  Set it to `drain` to process every value and check that the phase ends.
  `RECALL_TOPIC_BACKLOG_MODEL` can select one of the fixture's current-model
  IDs. The measurement is skipped when its mode is unset and needs no sidecars.
  Report elapsed time, raw selection reads, gate admission/wait time and write
  lock holds in the Bug, distinguishing sampled projections from measured full
  completion. Preserve the transaction and gate checks, including the input cap.
  With one Topic call in flight, 32 inputs per call and 660 ms per call, 175,000
  values require at least 5,469 calls, about 60.2 minutes before database or
  spacing overhead. Use measured full completion, with at least 1.5 times its
  duration, to size a phase-drain test budget; sampled projections cannot
  establish that budget. A fake measurement does not establish real-model
  release-gate success or change the gate contract.

  Test the guard by calling `Store.CheckTopicReembedPhase` and
  `Store.EndTopicReembedPhase` separately, putting a superseding start between
  them, never by timing a race. Prove both blocking predicates and removed
  or deleted exclusions. A successful end changes only phase plus normal
  spacing bookkeeping, preserves all other singleton fields and value data,
  and is one committed spaced `TopicTxPhaseEnd`, not a visible commit.
  Keep its record separate from read-only `TopicTxPhaseCheck` observations.
- **Whole served phases belong in `test/acceptance/topics_upgrade_test.go`.**
  Use `TopicUpgradeServedValues` for the small backlog, the existing fake
  controls for observable holds, and status or `WaitTopicEmbeddingState` to
  poll phase start and end under deadlines allowing the 10-second checker.
  Cover calls and search through the upgrade and phase, admin-only progress,
  gate sharing, restart without repeating completed values and a superseding
  upgrade. Check each serve launch's gate log separately because sequence
  numbers restart with the process. Compare surfaces while the observed
  state is held still. Counting partitions belong in
  `internal/store/topics_test.go`; core status tests cover audience, presence
  and store-to-wire mapping. A reverted resume or cancel never implies a
  Topic phase. `TestTopicsUpgrade_FailedRetrySuccess` is its own top-level
  parallel test and the sole served case that waits one real first-step
  backoff; all other retry cases use clocks in process.
- **Release Topic tests use the shared release fixtures.**
  `ReleaseHarnessOptions.Connectors`, `Visibility`, `Secrets` and
  `TopicsConfig` feed the same fixture writers as `ServeOptions`; never
  hand-write YAML or JSON. `BeforeStart` runs after the model configuration
  is written and before resident workers start, for seeding test-owned state.
  `ReleaseHarnessOptions.StateDir` accepts an existing directory owned by the
  calling test: configuration and fixtures are written only if absent, and
  the caller retains cleanup ownership. Empty uses a fresh directory removed
  by the harness. `RestartTopicReleaseServe` retains the same directory,
  model configuration and secrets without repeating `BeforeStart`.
  Nil fields preserve the harness defaults.
  The release-only `testkit/topic_release.go` supplies:

  - `TopicReleaseDeployment`: the connector, visibility, generated-secret
    and Topics-config fixtures, the admin caller and the owner-seeding hook.
    Its disabled JSONL connector creates no message work in the idle case.
  - `SeedTopicReleaseOwners` and `TopicReleaseOwners`: seven accepted
    placeholder bot records and their identities.
  - `TopicReleaseValue`, `TopicReleaseKey` and `TopicReleaseBacklog`: distinct
    English values of at most 1 KiB, small keys within the 768-byte key-size
    condition, and owner-grouped backlog populations up to 1,000 values.
    Populate through explicit calls within both public input bounds. Include
    the measured value in that population ceiling.
  - `SeedTopicReleaseMessageBackfill`: 50,000 real queued message embed items,
    seeded and checked before serve starts; it composes with the owner hook.
  - `TopicReleaseDisplayRanking` and `TopicReleaseRankingFixture`: 250 target
    values and 250 unrelated-control values, with a query naming only the
    target's display key.
  - `TopicReleaseAliasRanking` and `TopicReleaseKeyRanking`: two 250-value
    Topics, their keys and aliases, 250 unrelated controls and alias-only,
    into-key-only and from-key-only query texts. Values omit those key words;
    the merged key document stays within 768 bytes. Take all inputs from this
    fixture. `CheckTopicReleaseRanking` requires every target exactly once
    before any control, with a search budget covering the population. Preserve
    failing ranks and scores and escalate a real ranking failure; never move
    query words into values or make controls artificially distant to pass.
  - `SeedTopicReleaseAwaiting`: exactly 20,000 awaiting values across the seven
    owners, all within the value and key-size conditions above. First start
    serve to record its resolved model, then stop it. The untagged
    `SeedTopicAwaiting` helper in `testkit/topic_awaiting_seed.go` adds values
    through the real CLI/core path in stdin batches bounded by the sum of
    actual UTF-8 value bytes against `core.TopicPerCallLimit` and the supplied
    count against `core.TopicPerCallItemLimit`. Finish all adds,
    seed all current-model vectors at the live keys' versions through
    `TestOnlySeedTopicVectors`, then make real alias adds. This avoids one call
    per value without exceeding the per-call limit. Check exact awaiting,
    pending and failed counts before restarting; never hand-write model state.
    `RestartTopicReleaseServe` reuses the owned state and resolved model without
    repeating `BeforeStart`.
  - `TopicKeyChangeFreshness`: from key-change return through admin
    `awaiting_reembed` zero and successful ranking on both surfaces, including
    status and search round trips. Ranking failure after drain is final and
    keeps its diagnostic evidence.
  - `TopicTimeToSearchable`: the measured owner's own within-Topic semantic
    search, timed from add return until the target appears and
    `not_yet_searchable` is zero. It polls MCP during drain, then compares
    the settled page on CLI and MCP through `RunTopic` and
    `CheckTopicEquivalence`; comparing two changing pages would race the worker.

  `TestTopicsRelease_NewValueFreshness` retains the 60-second idle and
  120-second backfill targets. Its gate record checks the measured window:
  no message batch or intersecting/open stretch for idle, and message
  admissions before, within and after the backfill window, with message work
  still pending when the value becomes searchable.
  `TestTopicsRelease_DisplayKeySemanticRanking` waits for drain and admin
  pending zero, then checks both surfaces for every target ahead of any control.
  `StartReleaseFakeServe` and `StartReleaseUpgrade` run the fake-to-real
  upgrade on the same test-owned state directory; the initial `BeforeStart`
  hook is not repeated. `StartReleaseFakeServe` accepts an existing caller-owned
  `StateDir`, whose cleanup remains the caller's responsibility; otherwise it
  uses `tb.TempDir`. `SeedTopicReleaseUpgradeCorpus` seeds actual messages
  with fake-model vectors, and `SeedTopicReleaseUpgradeBacklog` supplies the
  seven-owner Topic backlog using `TopicReleaseUpgradeBacklog`, with room for
  measured additions. `TestTopicsRelease_ModelUpgradeFreshness` covers
  values pending at upgrade start and added during message upgrade or phase.
  It keeps message work waiting through the complete 120-second upgrade
  window. The phase measurement requires no message work and retains the
  60-second target, with the phase still running when the new value is found.
  Wait for a completed old-value backlog batch before adding the measured
  foreground value: the phase flag alone proves no backlog progress, and gate
  batches are logged only on completion. Record overlap-evidence failures
  without skipping the phase-drain check. Its final EA-13 phase-completion
  wait uses the test-owned 105-minute `TopicReleasePhaseDrainWait`.
  The phase rules define backlog priority, completion predicates and the
  10-second condition check, with no phase-drain deadline. Other startup and
  progress waits retain the 30-minute `TopicReleaseUpgradeWait`; the 60/120-second
  foreground freshness targets remain independent. Size the whole release
  ceiling separately according to the
  [release procedure](../release.md#2-validate-that-exact-commit).
  On failure, retain the test-owned
  state, both residents' separate gate logs and transaction log at the logged
  fixture path for investigation; remove that directory after investigation.
  After phase end it checks alias-only ranking from a pre-upgrade alias on a
  separate ranking owner. Keep the original seven-owner upgrade population
  and message workload intact when adding that ranking population.

  `TestTopicsRelease_KeyChangeFreshnessAndRanking` measures alias changes on
  250 values and merges of 500 values, querying each original key after merge.
  It checks all targets before controls through both surfaces within 60 seconds
  idle or 120 seconds during the full message backfill. Count the change within
  the at-most-500 awaiting condition and retain at most 250 new/pending values.
  `TestTopicsRelease_AwaitingBacklogFreshnessAndGate` retains the same new-value
  targets with the seeded awaiting population, idle and during the backfill.
  Measure the added value in a separate fresh Topic under an existing owner;
  zero `not_yet_searchable` does not make a stale-key Topic's ranking stable
  enough for sequential CLI/MCP parity reads.

  Gate observations come from `RECALL_EMBED_GATE_LOG`, decoded by
  `ReadGateLogFile`. In `testkit/embed_gate.go`, `GateTopicMeasurementWindow`
  starts at the first Topic admission while message work waits and ends at the
  first observed drain of either workload. Retain complete overlapping batches
  and stretches, including requests that reached before drain and complete or
  admit afterwards; clipping their times can hide a violation.
  `GateTopicWaitDurationViolations` compares each message's wait behind Topic
  work with one encountered Topic flight, alongside `GateTopicChecks` and
  `GateTopicInputViolations`. After either side drains, observe consecutive
  batches from the remaining side. For each alias, merge and new-value interval
  under backfill, `CheckGateMessageWindow` separately requires admissions on
  both sides of that interval plus intersecting message activity and a producer
  stretch. A nonempty pending queue alone proves no concurrent message work.

  `ObserveTopicQueries` in `testkit/topic_query_observation.go` records semantic
  and hybrid query start/return times and public-awaiting/message-queue samples
  before and after each query. Stop submitting when either workload is observed
  drained, including between modes. A terminal request straddling drain stays
  recorded but cannot count as overlap; that race alone is no product failure.
  `CheckTopicQueryOverlap` requires both modes to complete with both samples
  positive and actual message stretch/gate-wait evidence at return, inside both
  the freshness interval and the overall shared interval. All queries waiting
  until drain must fail this check. Background probes return observations and
  errors, never call `Fatal` or `FailNow`, and are cancelled and joined on every
  exit; `TopicTimeToSearchable` stays on the test goroutine.

  Query exclusion also requires `CheckTopicReleaseWorkerGate` from
  `testkit/topic_worker_gate.go`: correlate every resident Topic gate batch's
  inputs with its subsequent worker value outcomes and vector INSERT counts in
  `RECALL_TOPIC_TX_LOG`. Observe durable pending/awaiting drain, join serve and
  probes, then read complete logs. Close the final batch's write interval at
  that observed quiescence; never omit terminal batches or use a last-few-batch
  heuristic. A query accidentally admitted to the gate has no matching worker
  outcome write. Keep each restarted serve's gate sequence separate.

  Keep gate fairness and the separate input-cap check, transaction limits and
  spacing; these freshness tests record write-lock hold without asserting a
  per-transaction bound.

  Before every authorized release-tier run, complete the Task's pre-flight and
  the [long-suite disk pre-flight](../architecture/engineering-best-practices.md#requirement-b--pre-flight-disk-check-before-a-long-suite),
  then follow the [release validation procedure](../release.md#2-validate-that-exact-commit)
  within that authorization.
  Compilation and vetting do not establish real-backend freshness or ranking.
  Put measurements and release wall time only in external run records;
  an unperformed measurement stays explicitly unperformed.
- **Lexical plans, score equivalence and concurrent timings have focused checks.**
  `TestTopicPlan_LexicalScopedRead` captures the statement dispatched by the
  production read for both all-word and any-word matching. It pins bounded
  value FTS cursors, point key cursors, exact scope membership, single scoring
  passes and indexed Topic/source and candidate reads.
  `TestTopicLexicalScopedMatchesAcrossTopics` compares scoped results, exact
  score bits and cursor pages against filtered across-Topic results, with
  interleaved outsiders, pending merges and unpublished values.
  `TestTopicPlan_LexicalAcrossRead` pins combined value matching, bounded
  key-assisted matching and indexed Topic/source and candidate reads.
  `TestTopicPlan_LexicalAcrossValueOnlyRead` captures the production read
  after its key probe and requires a single direct matching/scoring cursor,
  without candidate or score-table materialization.

  `TestTopicBM25NativeEquivalence` compares `recall_bm25` with native `bm25`
  on the shipped WASM bundle, checking exact score bits across FTS detail
  modes, phrase and repeated-term queries, column filters and weights.
  `TestTopicBM25SingleColumnNativeEquivalence` covers the single-column
  default-weight fast path across full, column and no-detail indexes, large
  position gaps requiring multi-byte varints, repeated and overlapping
  phrases, Boolean and NEAR queries, no matches, and explicit weights.
  Keep native occurrence enumeration independent of the optimized scorer.
  The lexical fixtures compare results with the frozen SQL oracle in
  `topic_lexical_legacy_test.go`; `TestTopicLexicalValueOnlyLegacyEquivalence`
  exercises the direct path's owner-wide statistics, duplicate and
  token-equivalent words, bounded ranking and cursor boundaries. Compare
  exact score bits and independently derived cursor boundaries, so a missing
  candidate cannot be hidden by resuming only from the new query's results.

  `TestTopicLexicalLocalPerf` is opt-in and uses a test-owned temporary store
  with seeded fake vectors and fake inference. Run serially in the scheduler
  with Go 1.26, identical commands and resources on compared bundles:

  ```sh
  RECALL_TOPIC_LEXICAL_PERF=release-shape go test ./internal/store -run '^TestTopicLexicalLocalPerf$' -count=1 -v -timeout=30m
  RECALL_TOPIC_LEXICAL_PERF=single-topic go test ./internal/store -run '^TestTopicLexicalLocalPerf$' -count=1 -v -timeout=30m
  ```

  `release-shape` seeds seven owners, each with 100 Topics of 250 values and
  recorded fake vectors: 175,000 values and vectors in total. Keep the release
  workload's text, query, keys, aliases and seed unchanged. It collects 100
  samples per search form, rotating owners through the actual
  `ReadTopicLexical`, `ReadTopicKNN` and logged `core.TopicSearch` APIs,
  checking stable result bytes, keys and exact score bits. Store reads use
  `Depth=DefaultMaxTotal+1` (101) and `Take=DefaultK+1` (26); logged core
  searches use those paging defaults and return 25 results with a cursor.
  This stricter control exercises core's default paging. The real release
  timing fixture explicitly sets `max_total=DefaultK`
  (25), giving depth 26.

  Idle measurements cover within- and across-Topic lexical reads, the
  any-word lexical leg, both hybrid store legs, and logged core lexical
  search. Across-Topic store and logged core lexical reads also run during
  production Topic re-embedding and message embedding workers sharing one
  real embedding gate. Fake inference is paced to allow interleaved
  message and backlog admissions. Each concurrent window must prove Topic
  and durable message progress, completed admissions of both kinds, and
  committed Topic worker transactions overlapping measured reads. After both
  workers stop, validate the full final gate record with `GateTopicChecks`
  and `GateTopicInputViolations` through `CheckGate`, outside timed intervals.
  Keep lexical results stable during this load by retaining live FTS rows and
  old fake vectors through the model change.

  The seven-owner shape fails when p95 exceeds 120 ms for idle store
  lexical reads, 200 ms for concurrent store or idle/concurrent logged core
  lexical reads, or 1 s for both hybrid store legs. The idle 120 ms bound
  reserves headroom beneath the real gate's 200 ms target. Reports include
  GC collections, pause time and allocation deltas; logged core calls also
  report query-log latency before insertion and the remaining call time.

  `single-topic` seeds one owner with 25,000 values and fake vectors in one
  Topic to expose broad-scope cost; its 100-sample timings are diagnostic,
  without latency assertions. Neither shape includes real inference, RPC or
  hybrid fusion, so neither establishes end-to-end hybrid performance or
  compliance with the operation timing targets. Keep measurements in the
  external run record; the real-model release gate remains required.
- **Topic timing and write-lock tests use the shared performance dataset.**
  The release-only
  `testkit/topic_perf_dataset.go` supplies the seven-owner timing workload at
  default caps: each owner has 100 Topics of 250 English values, at most 1 KiB
  each, with two aliases per Topic. `NewTopicPerfDataset` checks endpoints and
  projected disk headroom before creating its one test-owned temporary
  directory; it removes that exact directory on test cleanup or interrupt.
  After serve's first real start records the current Topic model, `Build`
  stops serve, adds values and final aliases through core, then seeds
  deterministic unit vectors through the recorded-vector test entry point
  at the current model and key versions. No raw SQL, manual model-state
  writes or live-embedder dataset construction is permitted. Initial build
  happens once per test; churn uses the point-delete/insert reseeding entry
  point with serve stopped, as do destructive-sample restorations.
  Use this dataset rather than a private workload, and take sizes, sample
  minima, queries and targets from testkit constants. The
  [testkit package comment](../../testkit/doc.go) describes its API.

  `TestTopicsPerf_FullWorkload` completes search timings before write timings, with
  the full live workload and current vectors in all three conditions.
  `CheckReadResult` requires scoped search hits to omit the display key and
  validates their values against the requested Topic and owner; all-Topics
  hits instead identify their Topic by display key. Both reject duplicates.
  For held cleanup, restore each deleted Topic while serve is stopped,
  restart with the same
  hold, and require positive awaiting-purge alongside the full live workload.
  Timed merges use disjoint value sets; restore every delete/merge sample
  outside its RPC window. Every one of the six mutation sample types must have
  independently checked exact before/after key, value and usage snapshots,
  collected outside the timed RPC. Reject already-satisfied/no-op samples;
  state-only success cannot establish that the measured mutation happened.
  Use the snapshot and mutation helpers documented in
  [testkit](../../testkit/doc.go), whose unit coverage includes no-op rejection
  for all six writes. Reuse one initialized `MCPCallerSession` per owner:
  `CallTopicTimed` returns `TopicCallTiming` for the exact tool call, excluding
  dialing, initialization, argument construction and result validation.
  Attribute actual foreground transaction spans within that window after
  joined shutdown; reads have no Topic hold samples. The per-operation p95
  hold target is asserted; the absolute per-transaction ceiling is log-only
  in this test. See [performance targets](../architecture/topics-bounds.md#26-performance-targets)
  for operation classes and the status probe contract.

  `NewTopicLockDataset` extends that same base plan with independent
  worst-case fixtures. Its context uses the workload-derived
  `TopicLockFixtureTimeout` from fixture creation, independent of earlier suite
  time. The release-only `testkit/topic_fixture_budget.go` derives this safety
  deadline from three full 175,000-vector deletion passes at 32 vectors per
  batch, the stale pass's retained-live scan at 64 rows per batch, and four
  completion/state batches: `3 × ceil(175000 / 32) + ceil(175000 / 64) + 4 =
  19146` batches. Allow each batch 150 ms spacing plus the full permitted
  250 ms hold, then add four 12-minute churn rounds, two 13-minute merge
  windows and 45 minutes for setup and other work. Applying a 1.5x margin to
  that total yields `6h9m57.6s`. These are safety allowances based on the
  workload and observed phases, not performance assertions or a measured
  complete runtime. Budget regressions independently check the arithmetic and
  the outer release timeout's coverage of the fixture plus 1.5 times the
  observed remaining gate work.
  The operation timing test retains the suite deadline minus its two-minute
  cleanup margin.
  The outer Go test timeout still bounds the entire process; size it according
  to the [release procedure](../release.md#2-validate-that-exact-commit).
  `CheckTopicLockDisk` checks the disk floor plus
  `TopicLockProjectionBytes` and the disk watchdog before creating anything;
  reserve several GB for the full projection. The dataset owns one exact
  temporary directory, including state, pause files and logs. Starts, stopped
  writes and auxiliary work are registered against that ownership; cleanup
  and interruption join serve, CLI, probes and message loops before removing
  that exact directory. Never use shared scratch or a deployment default.
  Build once after the normal first real serve start records the current
  model, seed with serve stopped through the shared core/recorded-vector
  helpers, and assert every initial live value has a current-key,
  current-model vector with no pending, failed or re-embedding backlog.
  Restorations and pass seeds are stopped setup; restart the same state with
  its recorded real model, configuration and secrets. Raised fixture caps
  leave room for the extra scenarios without changing the timing workload.

  `TestTopicsWriteLock_HoldSpacingAndAvailability` retains every full workload:

  - A 25,000-value delete and disjoint 24,999-plus-1 merges in both directions,
    with physical purge/moves; one alias add/remove on a 25,000-value Topic.
    The one-alias calls and reverse one-value merge are single-transaction.
    A held-cleanup follow-up merge of one duplicate forces foreground
    completion of the outstanding large move while retaining 25,000 values.
  - The one-byte key/value Topic gains and loses all 2,667 aliases through
    `TopicAliasFullSetOf().Batches`, with embedding settled at the required
    boundaries. The original 2,667-alias add and 314,432-key add/remove lists
    remain count-limit refusals: no visible commit, lease, publish or staging
    transaction, and no shape change. The 314,432 distinct three-byte aliases
    still total 943,296 bytes, independently of their count overflow.
  - A single-transaction add of 256 values of 4,096 bytes and the full
    25,000-value add/remove population of 40-byte values remain. Successful
    population changes use `TopicValueBatches`; the original unsplit add and
    remove verify atomic count-limit refusals. No population is reduced.
  - Separate permitted read-bound add/remove calls make real mutations through
    `SeedTopicReadBoundSplit`. The killed CLI stages
    `TopicReadBoundMutationValues` absent values under that existing Topic;
    observe renewal before killing it, then expiry, the resident sweep and
    exact stage reclamation before another foreground write. Preserve the
    complete pre-existing seed and its current vectors. Only that killed CLI
    receives the short lease TTL. A permitted alias add uses
    `SeedTopicAliasReadBound` under held cleanup to prove continued checks,
    publication and re-embedding. Chunked setup never substitutes for these
    stage and lease lifecycle proofs.
  - A 64-value delete of exact 1 KiB values runs first, before compaction can
    move its vectors. Filler insertion places them in a chunk's final slots;
    `TopicVectorSlots` verifies the actual layout before the visible commit
    deletes exactly `TopicInlineVectorLimit` vectors. This untagged numeric
    wrapper calls `store.TestOnlyTopicVectorSlotsFromDir` with the owner-local
    Topic number and model: one read-only snapshot, no create/migrate, no
    write lock or lease, and only chunk IDs and zero-based offsets returned.
  - Four key-change rounds across the original owner's 100 Topics of 250
    values require exactly 25,000 worker replacements each. Stable recorded
    current-key anchors span the initial chunks so whole-empty-chunk deletion
    cannot bypass compaction. Churn requires both compaction and chunk
    deletion. Global three-in-four removal across another owner's Topic
    boundaries leaves exactly 6,250 values and also requires compaction.
  - Remove extras/anchors and restore exactly 175,000 recorded current vectors
    before independently seeding each phase-end and steady-start deletion pass
    with 175,000 unrecorded replaced-model vectors. Phase-end starts with all
    backlog members already re-embedded. The stale pass adds 175,000
    unrecorded current-model vectors under core-deleted non-live rows; hold
    cleanup through note clearance, require all 350,000 stored rows covered
    and exactly those stale vectors deleted, then release cleanup. Recorded
    current vectors and the no-missing-vector premise remain intact.

  `SeedPass` totals valid vectors across `TopicVectorPartitions` for the
  current and listed models. `TopicVectorCount` always filters by its literal
  model argument; an empty string does not request an all-model total.

  Reuse release-only `StartTopicLockProbe` for message-availability lock
  observations. It opens its own `store.Open` handle on the immutable owned
  dataset and writes only distinctive placeholder message query-log rows
  through `InsertQueryLog` every `TopicLockProbePeriod` (20 ms). Its wait is
  the whole write call's duration, an upper bound on lock wait, with no wait
  ceiling. An overrun starts the next call immediately; missed ticks are not
  replayed. `TopicLockProbe.Stop` joins the last write and closes the handle;
  `TopicLockProbeResult.Summary` reports attempted/succeeded/failed writes,
  error classes and p50/p95/p99/maximum duration. `MergeTopicLockProbeResults`
  computes whole-run quantiles from actual samples. Fail every write error and
  check successful writes against exact query-log row counts.

  Each measured window also runs `TopicLockMessageQuery` on a separate reused
  MCP session, requiring successful logged responses with request IDs; message
  load pauses only across deliberate serve stops/restarts. Session dialing
  and queries use a context detached from fixture cancellation, with the
  ordinary per-call backstop. Stopping the loop prevents its next query,
  joins any in-flight call and then closes the session; it never cancels an
  in-flight query to finish shutdown. A fixture deadline must not count as a
  message-query failure, while genuine query errors, per-call timeouts and
  session-close errors still fail the test. Hermetic lifecycle regressions
  cover deadline independence, joined shutdown and retained errors. Use
  `NewTopicLockRecordCursor` for killed-CLI progress: `Poll` consumes only new
  complete lines into bounded staging/renewal/sweep counters, retaining no
  full record list; `Close` releases it. Read complete transaction logs only
  after joined shutdown. Check deterministic limits over setup too; assert
  the absolute non-seed hold ceiling and cross-process recorded-end spacing
  only over measured windows. Untagged tests record holds and fail on
  deterministic limits, with the narrow served pass `worker_write` exception
  described above for hold assertions.
  `TopicLockDataset.GateRecords` reads each joined serve's gate log separately
  because sequences restart; `TopicLockEmbeddingInputs` includes straddlers
  when proving zero actual Topic admissions/inputs in no-worker pass windows.
  Zero worker commits alone cannot prove no embed was sent. Require every
  named changed transaction kind, exact scenario work and query-log counts,
  final no-work/lease/stage/pass state and every partition's chunk bound,
  including one chunk per empty partition.
  Keep the 30-minute `TopicPerfWait` phase backstop and independent derived
  `TopicLockFixtureTimeout`, along with the absolute 250 ms hold ceiling and
  real 150 ms batch spacing. Smaller batches increase spacing overhead; the
  operating budgets alone do not prove the full workload fits those limits.
  The outer release timeout does not extend either fixture deadline.
  Ordinary timed calls retain the 120-second `TopicSessionCallTimeout`.
  The held-cleanup follow-up merge uses
  `TopicLockMergeCompletionCallTimeout` from `testkit/topic_call_budget.go`:
  its earlier 24,999-row move needs 782 batches at the 32-vector delete cap.
  The budget allows each batch's spacing and full hold, doubles that allowance
  for work outside the lock and competing writers, then adds the ordinary
  call backstop: 745.6 seconds in total. Pass this budget through
  `CallTopicTimedWithTimeout`; extending only the caller's context leaves the
  nested ordinary call backstop in effect. An earlier parent deadline still
  applies. This is a completion backstop, not a latency assertion; retain all
  workload, hold and spacing checks. The untagged HTTP deadline regression in
  `testkit/topicrunner_test.go` checks ordinary and completion calls, each
  with and without an earlier parent deadline, at the outgoing `tools/call`.
  Count physical value reclamation with `TopicWindowPurgedValues`: include
  value-table DELETE statements from every committed transaction wholly
  inside the window, including `visible_commit` and merge completion as well
  as background cleanup. Logical removal marks and index deletes do not count.

  Topic release-tier timing tests run only through the `Makefile`'s release
  gate after its pre-flight, never overlap any other release timing work on
  the shared embedder, and record measured results only in the external run record.
- **The full-scale seeded write-lock regression runs without sidecars.**
  `testkit/topic_lock_seeded_test.go` keeps seven owners and 175,000 live
  values with seeded 1,024-dimensional vectors. It physically purges another
  25,000 values, then exercises steady deletion, phase-end deletion and stale
  passes, each starting with 350,000 vectors. It checks exact deletions,
  preserved current vectors, cleared pass state and final quiescence through
  production store transactions. Production vector-space maintenance between
  passes makes obsolete blob pages reusable while retaining every full pass
  population.

  Run this release-tagged, stopped-store regression separately from the real
  release gate, after the long-suite disk pre-flight:

  ```sh
  go test -tags release ./testkit -run '^TestTopicLockDataset_SeededFullScalePassesAndPurge$' -count=1 -v -timeout=3h
  ```

  The fixture steps only the batch-spacing clock; it measures actual monotonic
  write-lock holds and asserts the 250 ms ceiling. It establishes neither real
  inference behavior nor performance under the full concurrent release load,
  and cannot satisfy the real-model release gate.

  Its disk pre-flight reserves the full `seededTopicLockProjection`
  (4,505,165,824 bytes) above an 8 GiB free-space floor. Default local execution
  also enforces the 70% host disk watchdog. On a scheduler with shared Docker
  filesystem usage, explicitly prefix the command with
  `RECALL_TOPIC_SEEDED_DISK_POLICY=scheduler-reservation` to treat 70% as an
  alert. This opt-in applies only to this seeded regression. Both policies
  sample after production batches, enforce an owned-allocation ceiling equal
  to the projection, and retain free space for the floor plus the unspent
  reservation. The real-model write-lock disk watchdog remains strict.
- **Prove the background read-only checks exception from raw work and read-only facts.**
  Follow [topics-bounds.md §14](../architecture/topics-bounds.md#owner-scoped-background-read-only-checks):
  assert exact per-owner `ValueRowsRead`, including exclusions, and retain
  coverage of global order across owners, excluded prefixes and model/phase
  groups. Ordinary and backlog selection and the phase-end check share this
  single exception. Each owner visits at most its stored rows, with bounded
  memory; both phase blockers share one owner pass. A writer must commit
  while the shared snapshot stays open, selection must keep its original
  model and keys, and a check must keep its original phase snapshot. A held
  owner lease must block neither. The record checker accepts only the narrowly
  identified `worker_selection_read` and `phase_check_read` kinds with every
  read-only fact intact;
  fabricated negative records belong to the existing checker tests, and all
  write checks remain strict.
  Upgrade selection regressions must cover completed prefixes in both
  model-name directions and exact raw counts for disjoint model/outcome
  probes. Count the model-discovery candidate once, then continue strictly
  beyond its tuple; retain coverage across NULL, pre-upgrade and later first
  outcomes. Assert indexed streaming plans without value-table scans or new
  temporary sorts, including unqualified model reads whose plans depend on
  the owner guard of the new partial index.
  `TestTopicEmbedWork_RemovedCapProgressAndReadFacts` is an explicitly
  user-requested exception to the ordinary latency-assertion rule: seed the
  default live cap's worth of finally removed rows followed by one eligible
  value, assert progress and the exact raw count, and time only the production
  selection with `time.Now`/`time.Since`, excluding fixture construction.
  `TopicEmbedPerformanceBound` gives a generous 10-second CI backstop, not a
  performance target. Report the measured elapsed time on the Task, not as a
  tracked benchmark claim. Preserve this cap-prefix regression.
  `TestTopicReembedCheck_RemovedPrefixFindsBothBlockersAndNoBlocker` extends
  that same user-requested timing exception to phase checks: retain 1,000
  removed rows, put a live blocker at entry 1,001, and prove the phase cannot
  end for either a nonfailed backlog member or a failed nonmember with an
  older latest attempt. Also prove the all-removed check holds. Assert exact
  1,001-entry accounting and strict read-only facts for each call, time only
  the production check, and use the same generous performance backstop.
  Report measured times only on the Task. These populations include unpurged
  rows and are not a fixed physical-row cap or permission for other latency
  assertions. Snapshot/second-writer and held-lease tests prove independence
  separately; timing alone does not.
- **Store tests take placeholders from the `TopicStore*` fixtures** in
  `testkit/topics_fixture.go` (`TopicStoreKeys`, `TopicStoreValues`,
  `TopicStoreVector`, and the hash and derived-key golden tables), not from
  literals.
- **Add tests take their inputs from `testkit/topic_add_fixture.go`:** the
  value-rule refusals, the exact-size key, value and per-call builders, the
  embedding-bound and read-bound scenarios, `TopicsCaps.Config`, and
  `CoreTopicValues` / `CoreTopicAddRequest` to build a core add request.
  Only `testkit/topic_add_texts_test.go` spells the add texts and figures;
  other tests compare against the core constants. The file's header comment
  lists each helper.
- **The isolation script is data in `testkit/topic_isolation_script.go`.**
  `TopicIsolationBotAScript` and `TopicIsolationBotBScript` define the
  steps once, so the in-process and acceptance isolation tests run the same
  requests; extend the script, never copy a step into a test. The in-process test also runs
  `TopicIsolationBotACoreScript`, bot A's script followed by remove and delete
  steps over keys and values bot B holds too, and the acceptance test runs it
  too, so both isolation tests cover remove and delete. Its header
  comment says how to append steps. Its read steps (`TopicIsolationGetChain`
  and `TopicIsolationListChain`) read a get or list at their own page size
  and follow every cursor, and the run checks the page count and the items
  delivered together, so a chain that leaks across owners fails on both
  runners. The script's last step for bot A is `TopicIsolationStatusOwner`,
  which reads status as the caller and checks the owner block against the
  step's `WantTopicsStatus`; the key sets, table lines and walker rule for
  that block are in the status-shapes rule under
  [Repo-specific contracts](#repo-specific-contracts).
  In acceptance isolation, follow the per-operation rule in
  [Core principles](#core-principles), including for each final semantic
  pagination page. The script's Topic call and status-read helpers promptly
  cancel their own contexts. Both CLI and MCP leaves run serve: wait for
  clean-up after writes and before search comparisons so lexical scores come
  from a settled index.
- **Every Topic store test installs the record hook.** Call
  `testkit.RecordTopicTx(t, s)` right after opening the store (the
  `topics_test.go` setup helper does). It records the store's Topic
  transaction records (`store.TopicTxStats`) in process and, at cleanup,
  fails the test on any violation of the limit checks (`CheckTopicTxLimits`,
  the set `topicTxLimitChecks` in `testkit/topic_txlog.go` lists);
  assert nothing of the kind by hand. `testkit/topic_txlog.go` holds the checks
  (`CheckTopicTx*`, `CheckTopicTxAll`), the readers for a
  `RECALL_TOPIC_TX_LOG` file (`ReadTopicTxLog`, `ReadTopicTxLogs`) and a
  test of each check over fabricated records. Read-only selection uses the
  same hook and the strict facts linked above. The hook does not check lock
  holds or spacing; a test that wants them applies `CheckTopicTxHolds` or
  `CheckTopicTxSpacing` to the records itself. The record's contents and the
  file seam are in the doc comments of `internal/store/topic_txrecord.go`
  and listed in [Test seams](../operator/serve.md#test-seams).
- **Chunk deletion and compaction use the shared transaction checks.**
  `CheckTopicTxChunkRules` requires recorded chunk facts, at most one deleted
  chunk per transaction, no valid slots and a source other than the partition's
  newest chunk. `CheckTopicTxCompaction` requires partition facts for a batch
  that changes data and tests the strict threshold through
  `store.TopicPartitionOverCompactionThreshold`, using the shared factor and
  allowance. `CheckTopicTxInlineLimit` checks compaction against the independent
  `store.TopicCompactionBatchLimit` (64), rather than the visible-commit limit.
  These checks already belong to `RecordTopicTx`'s limit checks; retain the
  normal row-budget, vector-cap and point-delete checks too.
- **Dependency pins name the dependency and the required rework on failure.**
  Follow `TestVec0RowidsShadowTableMirrorsRowKeys` in
  `internal/store/vec_test.go`. The `TestTopicVectorSpaceLayout_*` pins there name
  sqlite-vec v0.1.6 and require reworking Topic vector-space reclamation and
  backup advice when the layout changes. Run them through `store.Open` with
  the shipped SQLite WASM bundle so they verify the runtime the service uses.
- **Batch-spacing tests never sleep for real.** Install a fake `Clock` with
  `SetClock` and replace the store's sleep seam beside it (`SetSleep`, in the shim
  `internal/store/export_test.go`), so the test steps time and reads the
  waits the runner asked for. Start the clock from `TopicStoreClockBase`.
  The design is [topics-bounds.md §15](../architecture/topics-bounds.md#15-batch-spacing).
- **Lease-expiry tests never sleep for real.** In process, step the store's
  fake `Clock` (`SetClock`, as above) past the lease period, or back more than
  two periods for the clock-stepped-back rule. A launched process takes a
  short period from the `RECALL_TOPIC_LEASE_TTL_MS` seam
  (`testkit.TopicStoreShortLeasePeriod`, written with
  `TopicStoreLeaseTTLValue`) and the test polls for the expiry. The rules
  and the seam are in the doc comment of `internal/store/topic_lease.go` and
  listed in [Test seams](../operator/serve.md#test-seams).
- **Staged-add tests hold and observe through `testkit/topic_pause.go`.**
  `SetTopicPause` arms the pause seam for the process (a test that sets it
  cannot run in parallel), `ReleaseTopicPause` lets the call publish, and
  `TopicPauseEnv` gives a subprocess's environment entries. Wait with
  `WaitTopicStageHeld` (a stage in staging and its batches recorded) or
  `WaitTopicCondition`; both poll under `TopicPauseWaitDeadline` and name what
  they last saw, so no test sleeps a fixed time. `TopicOffsetClock` is the
  store clock for a core-level test that must move a lease's expiry: it keeps
  following the wall clock, which the call's spacing retries need, and `Step`
  moves it. The file's header comment lists each helper; the seam's design is
  in the doc comment of `internal/core/topics_staged.go`.
- **Clean-up tests read, wait and hold through `testkit/topic_state.go`; they
  never sleep.** `TopicCleanupOutstanding` reports whether any owner has
  row work or vector-space clean-up outstanding, and the first kind, over a
  state directory. Row discovery comes first, including deferred merge moves,
  abandoned merge stages' collapse marks and empty merged-away records;
  vector work includes empty older chunks and over-threshold partitions,
  with chunk deletion before compaction.
  `TopicCleanupOutstandingForOwner(tb, stateDir, owner)` scopes the same
  read-only discovery to one owner without creating a missing owner.
  `WaitTopicCleanupDone` and `WaitTopicCleanupDoneForOwner(tb, stateDir, owner)`
  poll the combined reads under `TopicPauseWaitDeadline`; timeout diagnostics
  distinguish row work from vector space and name the fixed kind. Vector
  diagnostics give only numeric partition position, chunks, slots, valid
  vectors and empty-older counts, never owner, model, key or value text.
  `TopicRowCleanupOutstanding` and `TopicRowCleanupOutstandingForOwner`
  retain row-only discovery when that is the assertion's scope. Neither the
  combined verdict nor the row-only read is the KNN awaiting-purge condition,
  which concerns no-longer-live values that still have vectors.
  `CheckTopicConsistency` fails unless each owner's usage equals the totals
  recomputed from its live values and keys, no row lacks its Topic record and
  no clean-up is outstanding. Call it with no writer running, including
  serve's Topic embed worker. Unless embedding is held, first use
  `WaitTopicEmbeddingCounts` to wait for `Pending`, `Failed` and
  `AwaitingReembed` to reach zero, then `WaitTopicCleanupDone`, then check
  consistency. A key change or merge can
  re-embed values: replacing a vector can empty an older chunk after clean-up
  appeared done. A test that must see rows before they are reclaimed holds
  clean-up: `TopicCleanupHoldFile` makes the path,
  `ServeOptions.TopicCleanupHold` names it in the launched serve (or
  `TopicCleanupHoldEnv` gives the entry for another launcher), and
  `ReleaseTopicCleanupHold` lets the batches run. The sweep is never held. The
  seam is listed in [Test seams](../operator/serve.md#test-seams); the
  design is [topics-remove-cleanup.md §20](../architecture/topics-remove-cleanup.md#20-clean-up-and-the-expired-lease-sweep).
- **Vector-space tests read chunk metadata through `testkit/topic_state.go`.**
  `TopicVectorPartitions(tb, stateDir, owner)` returns partition counts and
  chunk facts; `TopicVectorSpaceOutstanding(tb, stateDir, owner)` reports an
  empty older chunk or an over-threshold partition. An empty owner selects all
  partitions. Both use the store's existing-database read-only snapshot,
  create or migrate nothing, return zero state for a missing or pre-Topics
  database, and read no vector blobs or value rows. They return no owner,
  key, value or cursor text. `CheckTopicChunkBound(partitions, emptyModels...)`
  uses `store.TopicPartitionWithinChunkBound` for the shared exact chunk bound;
  each named empty model must retain exactly one chunk and no valid vectors.
  Poll observable state under a deadline with `WaitTopicCondition`, never
  sleep for a fixed time. Store tests drive the discovery and batch APIs
  directly with the fake clock and sleep seam. The combined
  `TopicCleanupOutstanding` reads and `WaitTopicCleanupDone` waits include
  this vector-space verdict; loop tests must let the real worker drain both
  classes. Use the worker clock and `TopicCleanupVectorPollInterval` for idle
  discovery, accounting for the default 2-second poll and the 10-second maximum.
- **Vector-space populations come from `testkit/topics_fixture.go`.** Use
  `TopicVectorSpaceJustOverChunk` and `TopicVectorSpaceSeveralChunks` for the
  partition sizes, `TopicVectorSpaceRemovalStride` and
  `TopicVectorSpaceReembedRounds` for churn, and `TopicVectorSpaceRemoveIndex`
  for the predicate that removes three values in every four. Derive test
  populations from these names, never duplicate their sizes or arithmetic.
- **CLI responsiveness during vector reclaim has one explicit timing exception.**
  The user-requested serial `TestTopicsEmbedding_CLIReadsDuringVectorReclaim`
  uses `TopicVectorSpaceCLIReadPopulation` and `TopicVectorSpaceCLIReadBound`.
  Finish seeding and physical row purge before serve starts and before timing;
  hold the fake embedder after one committed call, then release real serve
  vector compaction. Each concurrent real CLI list and lexical search must
  overlap a committed compaction transaction and meet the generous 10-second
  CI allowance. This is no operator latency contract or permission for other
  timing assertions; the 120-second cancellation and 15-second readiness
  bounds stay unchanged. Compare complete responses before and after
  vector-only reclaim, then release embedding and check final chunk/vector
  totals, missing vectors and usage/index consistency. Keep transaction limits
  and 150 ms spacing strict; lock-hold durations remain observational.
- **Public input limits and store thresholds are separate fixtures.**
  `TopicAddCallLimitCases` and `TopicAliasCallLimitCases` cover 500/501 supplied
  items, duplicates/no-ops, exact byte boundaries and competing errors. Use
  core's constants for counts and expected catalogue errors; preserve raw
  builders, the fixture literal roster and equivalence on CLI, HTTP MCP and
  stdio MCP. Combine positionals with file/stdin items and validate invalid
  items beyond either bound. Assert byte-before-count and
  count-before-item-size/embedding precedence, including missing targets.
  Preserve 500 × 1 KiB and 256 × default-maximum 4 KiB acceptance.
  `TopicStoreAtThreshold`, `TopicStoreOverThreshold` and
  `TopicStoreRepeatedItems` remain lower-level store fixtures; they do not
  authorize over-limit public calls.
- **Successful bulk setup uses bounded calls or established store seeds.**
  `TopicValueBatches` bounds both count and raw bytes;
  `SeedTopicsThroughCore` and `SeedTopicsThroughCoreStateDir` use those
  independently atomic calls and check every part. Alias maximum-key setup
  uses `TopicAliasFullSetOf().Batches`. Keep original oversized lists as
  whole-call refusal cases, and keep full population, cleanup, embedding and
  merge/delete coverage. No helper supplies multi-call atomicity.
- **Staged-add mutations use permitted read-bound requests.**
  `SeedTopicReadBoundSplit(tb, store, owner, key, present, absent...)` seeds
  collision buckets whose combined reads exceed one transaction's bound but
  each individually fits. `present` values are live; optional absent values
  receive collision padding without their exact value row, so add can make a
  real mutation. The helper returns the complete visible seed in position
  order, present values first. Keep the requested present/absent list within
  both public limits and use at least two requested buckets. Compare complete
  before/after reads, usage, status and cursor continuation, and retain
  semantic/hybrid visibility. Use `TopicReadBoundMutationValues` for small
  real stage mutations; bounded setup alone proves no staging lifecycle.
- **Remove and delete inputs are named counts and a collision set.**
  `TopicStoreRemoveInlineValues` and `TopicStoreRemoveDeferredValues` (the most
  values a remove's visible commit deletes inline, with no current or listed model, and
  one more), `TopicStoreDeleteInlineValues` and `TopicStoreDeleteDeferredValues`
  (the same for the stored values of a delete, removed-but-unpurged ones
  included) derive from the store's limits in `testkit/topics_fixture.go`.
  `TopicStoreRemoveAtLimit` / `TopicStoreRemoveOverLimit` describe internal
  store capacity and exceed the public supplied-item limit, so a test never
  writes the figure; assert the outcome from the transaction record (rows
  deleted, marks, one transaction), not from counts the test computes.
  `TopicStoreHashCollisions` builds a value set that reaches the read bound
  through one hash, and `SeedTopicHashCollisions`
  (`testkit/topic_add_fixture.go`) seeds it, so a remove's or delete's
  by-bytes read passes the bound. `CoreTopicRemoveRequest` and
  `CoreTopicDeleteRequest` build the core requests. The design is
  [topics-remove-cleanup.md §19](../architecture/topics-remove-cleanup.md#19-remove-delete-and-deferred-physical-work).
  With no current or listed Topic model these counts carry no vectors. For a
  current model and no listed models, use `TopicStoreRemoveVectorInlineValues`
  / `TopicStoreRemoveVectorDeferredValues` and `TopicStoreDeleteVectorInlineValues`
  / `TopicStoreDeleteVectorDeferredValues` instead: the inline limit counts
  every possible vector, including absent ones. Served fixtures with a resolved
  embedder have a current model after normal or first-run startup; they use
  the vector counts. `TopicCurrentModel` reads that fact through the store's
  read-only accessor without creating or migrating a database.
- **Staged removes use permitted read-bound requests.** Remove selected
  present values from `SeedTopicReadBoundSplit` through a call within both
  public limits. The store's count thresholds remain lower-level tests;
  over-limit public lists are refusals. Do not use `SeedTopicHashCollisions`
  to prove successful staged removal: it puts one bucket past the bound,
  which the staged remove's check cannot split. Observe a staged remove as a staged add
  (the pause seam and `testkit/topic_state.go`), and assert that before the
  publish no read, count or usage shows its marks, from the transaction record
  and the reads, not from counts the test computes. The design is
  [topics-staged-writes.md §9](../architecture/topics-staged-writes.md#9-staged-writes-and-the-owner-lease),
  The staged remove.
- **Read stage and lease state through `testkit/topic_state.go`.**
  `TopicStagedWrite`, `TopicLeaseUnexpired` and `TopicStageStates` read a
  state directory read-only and never wait on the write lock, so they are
  safe beside a running serve. `TopicLeaseUnexpired(tb, stateDir, now,
  period)` takes the store clock's time in process; a subprocess test passes
  the wall clock and the launched process's lease period,
  `testkit.TopicStoreShortLeasePeriod`. Outside `internal/store`, never
  query the stage or owner tables from a test; the store's own tests query
  them directly.
- **Acceptance tests of keys, values and input forms take their inputs from
  `testkit/topic_accept_values.go` and `testkit/topic_parity_add.go`.**
  `TopicRawArgsAddBytes` builds the exact argument bytes of an add (invalid
  UTF-8 and U+0000 included) for `RunMCPTopicRaw`, and
  `TopicRawAddCLIRequests` gives the CLI request equivalent to each failing
  raw payload. `TopicsConfigOfCaps` writes every cap of a `TopicsCaps`;
  `TopicSizeScenarioOf` is the lowered-size-cap scenario; `TopicRaceTopics`,
  `TopicRaceValues` and `TopicRaceStorage` are the concurrent-add scenarios;
  `TopicSeparationScriptNew` and `TopicSeparationScriptEditDelete` are the
  message-side scripts of the durability and separation tests.
  `TopicAddOversizeOfDefaults` and `TopicAddCapCases` give the over-limit
  inputs and the one-refusal-per-cap cases of the parity rows, and
  `TopicCLIArgsFlagsAround` the argument order that puts a flag before the
  positionals. Sizes are computed from core's constants, never written. The
  header comments list each helper.
- **Staged-add tests across processes use `testkit/topic_bulk.go`.**
  `TopicBulkValues`, `TopicBulkBatches`, `TopicOutcomes` and
  `TopicBulkUsage` build bulk data and expected results and usage. Successful
  large populations use explicit bounded calls; held-stage cases seed the
  permitted read-bound fixtures above, retaining complete pre-existing
  contents. Multi-batch cleanup restart uses a large exempt delete rather
  than an over-limit add. `StartTopicCLI` starts `recall topic add` as a child the test can kill
  (`TopicCLIProc.Kill`) while its stage is held; `StartTopicMCPCall` runs an
  MCP add without waiting and `WaitTopicCall` collects it;
  `DialTopicDroppable` gives an MCP session over Streamable HTTP whose
  connections `Drop` resets mid-call, the real dropped client; and
  `WaitTopicStageAbandoned` polls until a stage is abandoned and no lease is
  unexpired. Pair them with the pause seam above and a lease period from
  `TopicBulkLongLeasePeriod` (nothing waits it out) or
  `TopicBulkKilledLeasePeriod` (a test waits it out). Every wait polls under
  a deadline. Observe a killed holder's lease immediately after the kill,
  before an expensive snapshot can outlast it. For a killed merge, after
  expiry and the waiting writer's result, verify both original Topics'
  complete contents plus exactly the waiting write, then check consistency.
- **Every launched Topic process records `RECALL_TOPIC_TX_LOG`.**
  `testkit/topic_launch.go` gives each serve and each CLI child of a harness
  one test-owned record file; at the launching test's cleanup the merged
  record is read and the test fails on any row-budget, vector-cap,
  inline-limit, point-delete, chunk or batch-spacing violation. The 250 ms
  lock hold is recorded, with the narrow served pass `worker_write` assertion
  described above. The comparative startup timing exception is described under
  [Startup schema scaling](#startup-schema-scaling); it does not permit
  transaction hold-time assertions. A caller that already
  sets the variable keeps its own file
  (`TopicTxLogPath` finds it). `testkit.StartStatusDeployment` honours
  `MatrixOptions.TopicsConfig` as `StartVisibilityMatrix` does.
- **Read tests take their order and identities from the read-order
  fixtures** in `testkit/topics_fixture.go` ([topics-reads.md §17](../architecture/topics-reads.md#17-reads-and-topic-cursors)
  gives the design). `TopicReadOrderKeys` (and `TopicReadOrderKeyWritten`
  for a call through core) are keys whose folded order differs from their
  written order, the order list reads them; `TopicOwnerIdentityOf` and
  `TopicOwnerIdentities(n)` build distinct well-formed owner identities in
  the bytewise order owners reads them (from n = 10 that differs from index
  order). `TopicGetResultKeys`, `TopicListResultKeys`, `TopicOwnersResultKeys`
  and their row lists give each result's JSON keys in order, and
  `TopicMarkupKey` and `TopicMarkupValue` give the `<`, `>` and `&` text for
  the encoder's literal-text rule. Their literals are in
  `AllTopicFixtureLiterals`.
- **Search tests take their words, seeds and sizes from the search fixtures**
  in `testkit/topics_fixture.go` ([topics-search.md §21](../architecture/topics-search.md#21-lexical-matching-and-scoring)
  gives the rules they exercise): the tokenless query words (punctuation only,
  emoji, and a digits-only word that the tokenizer keeps, which proves
  tokenlessness comes from FTS5's tokenizer), the search pairs (accent, `Straße`
  against `strasse`, casing), the multi-token words with their seeds (both tokens
  in the value, both in the key, one in each), the search seeds and tie sets (a
  key holding a query word that no value holds, the reverse, both, and the
  equal-score sets whose order the folded display key and the position decide),
  the seed with more matches than the default search budget, the score-equality
  scenario (a keyless-of-query-words Topic seed beside a message corpus of the
  same texts), the search-text size scenarios (exactly the embedding bound and one
  byte over, plain and escape-heavy, derived from core's constant) and the mode
  strings. Each member's doc comment names the case it serves, and its literals
  are in `AllTopicFixtureLiterals`; a search test holds no query word, key,
  value or size of its own. The same file holds the refusal fixtures of the
  shared tables: `TopicSearchBadModes` (a message-search mode, the empty mode, a
  mode with a quote and a control byte, another casing, each with its refusal),
  `TopicSearchTextInvalidUTF8`, `TopicSearchTextBlank`, the want-texts
  `TopicSearchWantTextRequired`, `TopicSearchWantTextInvalidUTF8` and
  `TopicSearchWantEmbedderDown`, and the per-owner data of the identity matrix
  and the isolation script (`TopicSearchOwnerKey`, `TopicSearchOwnerMarker`,
  `TopicSearchOwnerValue`, `TopicSearchOwnerSeeds`), where each owner's one value
  holds a marker no other owner's holds, so a search that reached another
  owner's data shows.
- **A test that compares lexical scores waits first.** Staged values and
  purge-pending rows count in the owner's statistics until they are published
  or purged ([topics-search.md §21](../architecture/topics-search.md#21-lexical-matching-and-scoring)),
  so a score comparison, the isolation script's included, first waits for the
  owner's staged writes and clean-up to finish, with
  `WaitTopicCleanupDone` and the stage-state waits above, never a sleep.
- **Store tests of the lexical read live in
  `internal/store/topic_lexical_test.go`.**
- **Alias add and remove take their inputs from
  `testkit/topic_alias_fixture.go`** ([topics-keys-merge.md §22](../architecture/topics-keys-merge.md#22-keys-aliases-and-key-versions)
  gives the design). The alias placeholders (`TopicAliasWombat`,
  `TopicAliasPlatypus`, `TopicAliasCapybara`, their `...Upper` spellings that
  fold equal, their `TopicAliasWord...` search words, and `TopicAliasPadded`),
  the bulk builders `TopicAliasKeys` and `TopicAliasKeysOfSize`, the 2,668-key
  set (`TopicAliasFullSetOf`), the CE-17 embedding-bound scenario
  (`TopicAliasBoundScenario`), the per-call limit lists
  (`TopicAliasCallLimitCases`) and the CE-23 refusal pairs (`TopicAliasPairs`)
  are documented where they are declared; take sizes from them, never a
  literal. `testkit/topic_alias_caps_fixture.go` holds the cap and concurrent
  write scenarios, invalid alias texts and raw-byte builder
  `TopicRawArgsAliasBytes`; `TopicRawArgsAlias` in `topic_raw_args.go` builds
  exact escaped payloads for `RunMCPTopicRaw`. A held CLI write's
  `TopicCLIProc.Result` (`topic_bulk_alias.go`) collects and decodes its result
  after the hold is released. The isolation alias scripts are
  `TopicIsolationBotACoreAliasScript`
  and `TopicIsolationBotBAliasScript` in `testkit/topic_isolation_script.go`.
- **Staged alias add checks use the permitted read-bound fixture.**
  `SeedTopicAliasReadBound` and `TopicAliasReadBound` create a Topic whose
  largest-live-value walk crosses the read bound and continues across
  snapshots. The optional live value preserves an existing caller fixture;
  extending an existing Topic does not seed its live value again. Removed
  large values are prepared through the store path, where public list limits
  do not apply. Hold cleanup when resident serve must retain those rows.
  `TopicAliasRouteItems`, `TopicAliasRouteOutcomes` and `TopicAliasRefusals`
  build identical permitted calls for inline and read-bound routes; keep the
  supplied count within core's public bound. The internal
  `TopicAliasAtThreshold` / `TopicAliasOverThreshold` counts remain store
  capacity fixtures, and larger public lists assert count refusal. An alias
  add stages no rows: hold before publish and prove that no read, key version,
  key document or usage shows its new keys. Compare whole results, errors and
  final key order/document/usage with the same inline call. Retain owner
  serialization, other-owner progress, renewal, cancellation, lease loss,
  killed CLI and subsequent-write recovery coverage.
- **Merge counts and collapse inputs come from `testkit/topics_fixture.go`.**
  Use `TopicMergeUnderLimit`, `TopicMergeAtLimit` and `TopicMergeOverLimit`
  around the source-count threshold, `TopicMergeCollapseAtBudget` and
  `TopicMergeCollapseOverBudget` for collapse reads/work, and
  `TopicMergeDeferredCount` for several completion batches. Build differently
  ordered inputs with `TopicMergeCollapseSet`, which returns target/source
  values and the expected merged order. `CoreTopicMergeRequest` in
  `testkit/topic_merge_fixture.go` supplies both keys, including empty ones.
  The shared source-plus-probe read bound applies even below the live-source
  threshold: the over-budget fully duplicated no-model case signals staging,
  rather than reaching a single-transaction deferred merge.
- **Staged merges compare whole results with the single-transaction form.**
  Use the named merge counts above on both core entry forms, with and without
  collapse, and compare outcomes, counts, visible positions, keys, key order,
  key documents, versions and recomputed usage. `SeedTopicMergeValues` in
  `testkit/topic_merge_fixture.go` seeds both Topics without staged add, so a
  merge test can exercise large inputs and collision buckets independently of
  add's bucket limit. `TopicMergeBoundSet` supplies inputs that fit separately
  but exceed the combined merge bound; compare bound refusals and error order
  across both routes. Exactly `TopicMergeAtLimit` source values may stage when
  a duplicate probe takes the shared source-plus-probe allowance past its bound.
  Cover continuation through a collision bucket and each Topic's largest-value
  walk, and assert physical inline or deferred placement separately from the
  routing choice. Store tests cover staging, published and abandoned marks,
  spaced mark batches with lease renewal, atomic publish and usage. Core tests
  use the shared pause and fake-clock seams to observe invisibility before
  publish, waiting same-owner writes, independent other-owner writes,
  cancellation and lease loss. Complete earlier moves under the lease before
  checks and verify a waiting second merge completes a published deferred move.
  Record every transaction with `RecordTopicTx`; waits observe state under a
  deadline. The design is [topics-staged-writes.md §9](../architecture/topics-staged-writes.md#9-staged-writes-and-the-owner-lease),
  The staged merge.
- **Outstanding-move tests compare reads before and after completion.**
  `SeedTopicOutstandingMerge` in `testkit/topic_merge_fixture.go` builds a valid
  committed deferred snapshot through the ordinary test seed and explicit
  placement/key/counter setup, without requiring a staged merge. Derive its
  sizes and overlapping inputs from the named counts and collapse builder
  above; store tests can arrange equivalent state directly to exercise stage
  marks. Compare values and visible positions, key order/documents, usage,
  get/list pages, lexical matches and status across bounded
  `RunTopicMergeBatch` calls and a reopen/resume. Lexical scores retain the
  non-live-index statistics exception above. Foreground completion moves an
  in-flight removal/collapse mark intact, with unchanged stage and lease state;
  clean-up leaves values with staging-stage references or marks in place and
  also protects anomalously finished leased stages. Test both modes and their
  interleaving through the shared batch. Apply
  `RecordTopicTx` to completion transactions and use the fake clock for spacing.
- **Surface merge bounds share the CE-18 scenario.**
  [`TopicMergeBoundScenario`](../../testkit/topics_fixture.go) computes the
  8,075-byte refusal and exactly 8,000-byte acceptance from the shared bound,
  keys and value. Seed it with `SeedTopicMergeBoundState` and take lowered caps
  from `TopicMergeLoweredCaps` in
  [`testkit/topic_merge_fixture.go`](../../testkit/topic_merge_fixture.go).
  Compare both surfaces at default caps and each lowered cap; derive counts
  and sizes from the scenario, never duplicate its arithmetic in a test.
- **Acceptance reads across an outstanding move compare whole snapshots.**
  [`TestTopicsBulk_MergeRoutesAndDeferredReads`](../../test/acceptance/topics_bulk_test.go)
  seeds through `SeedTopicMergeState`, holds serve's clean-up with
  `TopicCleanupHoldFile` / `TopicCleanupHoldEnv`, and reads whole get chains,
  list, usage, status and lexical match sets. Release with
  `ReleaseTopicCleanupHold`, wait through `WaitTopicCleanupDone`, then compare
  the same reads and call `CheckTopicConsistency`. Lexical score comparisons
  retain the statistics exception above; compare match sets across clean-up.
  Clean-up holds do not hold embedding. For status equality across completion,
  hold embedding at an observed committed state: install `NewTopicEmbedPause`'s
  `Env` before serve starts, call `Wait` before merging to observe the second
  embed call held after one full batch committed, and keep it held through
  both read phases. These merge fixtures retain that batch in the survivor.
  `TopicMergePausedOwnerStatus(want)` derives the complete owner block from
  fixture contents and `GateTopicWorkInputs`: not-yet-searchable is
  `len(want)-GateTopicWorkInputs`, and awaiting-re-embed is
  `GateTopicWorkInputs`. Assert that independent block on both CLI and MCP
  before and after clean-up, as well as equality across completion.
  Full bulk snapshots use `K=core.MaxK` and `MaxTotal=math.MaxInt64` to
  retain every item with fewer CLI launches; compare both surfaces on every
  page. Keep the threshold and collapse cases, clean-up holds and transaction
  checks, plus dedicated small-page and deferred-cursor tests.
- **Concurrent merge tests need a serial-order oracle.**
  [`TestTopicMergeConcurrent_ResultsAndStateHaveASerialOrder`](../../test/acceptance/topics_aliases_merge_test.go)
  runs merge against add, remove, delete, alias add, alias remove and merge.
  Compare the concurrent results and final snapshot with both sequential
  orders, including result outcomes, rather than replaying one completed merge.
  Wait for clean-up and use `CheckTopicConsistency` to prove usage equals
  stored data and no orphan rows remain. Keep each process's transaction
  recording and limit checks enabled.
- **Purge bounds cover examined candidates, not just deleted rows.** In
  `internal/store/topic_purge_test.go`, run the production SQL through the
  store's linked SQLite runtime and compare VM/full-scan steps for the named
  small and large live-source counts in `testkit/topic_merge_fixture.go`.
  Live-source growth must not increase candidate or discovery work. Use its
  protected-prefix count to exceed the read allowance, check every examined
  row (protected rows and duplicates included) in `ValueRowsRead`, and drain
  through repeated discovery seeds while preserving active marks, stages and
  leases. Recheck seeds that became protected or disappeared; cover sparse
  finished-stage branches and deleted or missing owner-scoped targets. Compare
  reads and counters before and after; duplicate candidates delete once.
  Purge's monotonic candidate-admission guard may stop the stream after the
  first safe candidate; assert actual examined counts and eventual exact
  reclamation without assuming every productive batch fills its read or
  vector allowance. The operating and hard limits are in
  [topics-remove-cleanup.md](../architecture/topics-remove-cleanup.md#batches).
  Move, abandoned-mark and published-stage-reference batches also charge every
  raw candidate before filtering; verify protected-prefix progress, stale seeds
  and fixed VM work for their bounded production streams.
- **A new Topic statement gets a plan case** in
  `internal/store/schema_plan_test.go` that references the production SQL
  constant, never a copy of the text (see the plan rule above). Purge's bounded
  candidate stream must use the indexed branches, `CO-ROUTINE` and `UNION ALL`,
  without materialization or a temporary B-tree. A derived coroutine consumer
  is allowed only in its matching parent scope; negative cases must still
  reject real table scans when a table and coroutine reuse an alias.
  Mark-clearing and stage-reference-clearing streams may appear as a flattened
  `COMPOUND QUERY` with `UNION ALL` instead of a coroutine; require bounded,
  indexed streaming without materialization or a temporary B-tree, and primary-key
  access for their set UPDATEs.
- **Every new Topic operation or search mode joins the shared tables:** the identity
  matrix and the parity test (`test/acceptance/topics_identity_test.go`,
  `topics_parity_test.go`), the error-tier table, rejection redaction
  (`invocation_log_cli_rows_test.go`, `mcp_invocation_log_test.go`,
  `mcp_stdio_dispatch_test.go`), the never-exposed sweep
  (`secrets_never_exposed_test.go`), the query-log table
  (`topics_logging_test.go`) and every loop over `mcp.Tools()`. Search
  has rows in each of them, in the pagination, cross-surface cursor, admin,
  caps, keys-and-values, bulk and isolation tests as well, and its own
  acceptance file, `topics_search_test.go`.
  Alias add and alias remove join these tables and the caps, bulk, admin,
  keys-and-values, pagination and isolation tables; their operation-specific
  cases live in `topics_aliases_merge_test.go`.
  Merge joins the same tables; its demo, no-op and concurrent cases live in
  [`topics_aliases_merge_test.go`](../../test/acceptance/topics_aliases_merge_test.go),
  and its threshold, held-stage and outstanding-move cases in
  [`topics_bulk_test.go`](../../test/acceptance/topics_bulk_test.go).

## Startup schema scaling

`cmd/recall/serve_startup_scale_test.go` contains
`TestServeStartup_ScalesWithOwnerSchemaAndTopicCount`, an explicit performance
regression for schema growth before the MCP listener answers. It is the narrow
exception to the ordinary rule against latency assertions: the large pristine
starts and steady restart must fit `4 * small-control duration + 3 seconds`,
with a generous multiplier and scheduling allowance on the same host. This is
not a general constant-time guarantee or permission to time Topic operations.
Each launch also retains `testkit.DefaultReadinessTimeout` (15 seconds), checks
that the child owns the listener and requires a real HTTP response from `/mcp`.
No failed launch is retried and no readiness deadline is increased.

The serial regression uses `TopicReadPagePopulation`, `TopicReadSmallSize`,
`TopicReadLargeSize` and `TopicReadLargeCaps` from
`testkit/topic_read_fixture.go`. Its controls distinguish Topic-count growth
within one owner (`list`) from owner/schema growth (`owners`). The latter two
use `MaxK+1` Topics: currently 1,001 Topics under one owner, or one Topic each
under 1,001 owners. Fixture creation and shutdown are outside the startup
timer. The ordinary test makes four starts: a pristine small control, pristine
list and owners cases, and a steady restart of the successful owners database.
It checks the durable current-model record, complete logical Topic data and
per-owner indexes through `ReadTopicStartupDataSnapshot`, and every launched
process's Topic transaction limits. The business-data comparison permits the
background worker's embedding outcomes, vectors and batch spacing to advance;
it does not require startup to leave those derived fields unchanged.

Run the focused regression with:

```sh
go test ./cmd/recall -run '^TestServeStartup_ScalesWithOwnerSchemaAndTopicCount$' -count=1 -v -timeout=4m
```

### Repeated measurements

The `startupmeasure` build tag adds two serial diagnostics in
`cmd/recall/serve_startup_measure_test.go`. Ordinary suite runs do not execute
the repeated measurement matrix.

| Test | Measures |
|------|----------|
| `TestServeStartupMeasure` | One pristine serve launch and a distinct steady restart of the same successful database per iteration; a failed pristine launch omits its restart |
| `TestServeSQLiteOpenMeasure` | `InstanceDataNames`, `Store.Open` and three separately held connections followed by an embedding-state singleton read, without background workers or competing write transactions; no latency assertion |

Create a private evidence directory before running either test. Both require
`STARTUP_ARTIFACT_DIR`; `STARTUP_FIXTURE` selects `owners` (default), `list` or
`small`. The harness caches stopped fixture files and copies them to fresh
test state outside each startup timer. It uses fake sidecars and hermetic
test environments.

The measurement runner owns every evidence directory it creates and removes
each exact directory after the investigation and required evidence capture
are complete, including its copied databases, logs and profiles. Follow the
[artifact cleanup rules](../architecture/engineering-best-practices.md#requirement-a--delete-test-artifacts-once-no-longer-needed);
never sweep shared temporary directories.

On Linux, choose four CPUs allowed by the current affinity and use that same
set for every comparison. The following example uses CPUs 0–3:

```sh
startup_artifacts=$(mktemp -d)
env STARTUP_ARTIFACT_DIR="$startup_artifacts" STARTUP_FIXTURE=owners GOMAXPROCS=4 \
  taskset -c 0-3 go test -tags startupmeasure ./cmd/recall \
  -run '^TestServeStartupMeasure$' -count=20 -v -timeout=25m > "$startup_artifacts/run.log" 2>&1
```

Run the same command in a distinct evidence directory under controlled CPU
load: two owned, bounded CPU burners on those same four CPUs, with their PIDs
recorded and both stopped and reaped afterwards. Preserve the same Go build,
affinity and `GOMAXPROCS=4` in both modes. Twenty iterations in each mode
produce 80 starts across pristine/restart and idle/loaded, provided every
pristine start succeeds. Run `small` and `list` controls under both modes too.
Record the exact command, source revision and bundle hash, environment,
affinity, CPU quota and pressure/load counters alongside the logs. The outer
25-minute test timeout bounds the measurement run; each launch still has the
15-second readiness bound.

Each serve start logs `STARTUP_METRIC` JSON with phase, duration, readiness,
exit result, PID, CPU usage and peak RSS. The evidence directory holds copied
fixtures, timestamped child stderr, Topic transaction logs, readiness-time
`/proc` snapshots and goroutine stacks when startup reaches the diagnostic
sampling points. `STARTUP_PROFILE=1` additionally captures child CPU profiles.
Keep raw failures in the report; summarize each mode/phase separately with
sample count, min/median/p95/max and timeout count. Do not replace a failed
sample with a successful relaunch.

For isolated connection measurements, use the same environment and fixture
selection, but select `'^TestServeSQLiteOpenMeasure$'` and `-count=1`; inspect
its `STARTUP_SQLITE` lines. This separates connection/schema initialization
from the singleton query's own work.

`RECALL_TEST_STARTUP_SQLITE_WASM` is a test-child-only regression sensitivity
seam: it selects an explicitly supplied WASM file before that child's first
connection. The parent fixture builder keeps the shipped bundle. An
[unpatched source rebuild](../../internal/sqlitewasm/README.md#rebuild-and-verify)
can demonstrate that the comparative regression detects the guard problem.
`TestServeStartupMeasure` refuses this override; normal measurements use the
shipped bundle, with build overlays and bundle overrides cleared.

## Running

```
go build ./... && go vet ./...   # compile and vet
go test ./...          # unit + untagged acceptance; no sidecars needed
go test -tags integration ./...  # live llama-server probes; set RECALL_LLM_INTEGRATION_URL
make fmt-check          # fail if any Go file is not gofmt-clean or does not parse, repo-wide
make release-validate  # release-tagged suite; requires real TEI + llama-server
```

`go test ./...` includes a repo-wide gofmt check, and `make fmt-check` is the
standalone always-fresh gate. See
[engineering-best-practices.md — Formatting](../architecture/engineering-best-practices.md)
for how the two mechanisms work and the test-cache caveat.

Before a long suite (acceptance or eval), check free space first — `df -h
"$HOME"`. Below ~8 GB free, clean your own stale `recall-*` scratch (never
`$TMPDIR/recall-tmp`, whose instances belong to running test processes;
dead ones are reaped automatically) or stop and escalate rather than
running; see
[engineering-best-practices.md — Test artifact & disk hygiene](../architecture/engineering-best-practices.md).

### Container runner

`deploy/jobsched/untagged/Dockerfile` and `run-suite.sh` provide a generic
runner for the untagged suite. Build from a self-contained clone with its
own `.git` directory and full history, because host-neutrality checks scan
tracked files and commit messages:

```sh
docker build -t recall-untagged -f deploy/jobsched/untagged/Dockerfile .
docker run --rm --network none recall-untagged
```

The image uses Go 1.26 and a non-root user. Building downloads dependencies;
running needs no network. It executes `go test -count=1 -timeout 45m ./...`
and `make fmt-check`. The last line reports `RECALL-SUITE: PASS` or
`RECALL-SUITE: FAIL` with package counts and failure details; exit status is
0 for a pass and 1 for a failure. Live integration and release validation
remain separate required checks in their applicable gates.
