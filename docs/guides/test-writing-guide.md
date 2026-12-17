# Test writing guide

How to write tests in this repo. This file is the entry point: where tests
live, the core principles, and how to run them. The rest is beside it:

- [test-writing-contracts.md](test-writing-contracts.md): the repo-specific
  contracts (fixtures, visibility, secrets, isolation pins, temp dirs,
  processes, ports, parallelism).
- [test-writing-topics.md](test-writing-topics.md): the rules for Topic tests.
- [test-review-guide.md](test-review-guide.md): the review checklist.

The `testkit` package comment ([testkit/doc.go](../../testkit/doc.go)) and
each fixture file's header comment are the inventory of harnesses, runners
and fixtures. This guide gives the rules for using them.

## Where tests live

| Kind | Location | Runs with |
|------|----------|-----------|
| Unit tests | Next to the code (`internal/<pkg>/*_test.go`) | `go test ./...` |
| Acceptance tests | `test/acceptance/` | `go test ./...` (untagged tier) |
| Release-tier acceptance | `test/acceptance/` with `//go:build release` | `make release-validate` only, after the [PID-namespace check](../release.md#2-validate-that-exact-commit) |
| Full-scale seeded Topic regression | `testkit/topic_lock_seeded_test.go` with `//go:build release` | Scoped command in [test-writing-topics.md](test-writing-topics.md#the-full-scale-seeded-write-lock-regression); no sidecars |
| Live llama-server probes | `internal/llm/`, `test/acceptance/` with `//go:build integration` | `go test -tags integration`, against the server `RECALL_LLM_INTEGRATION_URL` names (see below) |
| Shared scaffolding | `testkit/` | imported by the above |

Every test package links `testkit/proctmp`: a package whose tests do not
import `testkit` blank-imports it
([test-writing-contracts.md, Processes, files and temp dirs](test-writing-contracts.md#processes-files-and-temp-dirs)).

Untagged `go test ./...` must NEVER dial real backends, require a GPU, or
touch release state directories. Tests that need the real TEI or
llama-server sidecars carry the `release` or `integration` build tag. The
integration tests dial the llama-server `RECALL_LLM_INTEGRATION_URL` names,
meant to be a scratch server; unset, they fall back to `RECALL_LLM_ENDPOINT`
and then to `127.0.0.1:8081`, the live chunker on a host running a recall
stack. The one untagged real-backend test, the TEI smoke test
(`internal/embed/tei/smoke_test.go`), skips unless `RECALL_TEI_SMOKE_URL`
names a TEI endpoint.

### Untagged tests never reach a live sidecar

recall resolves the embedder's URL from `RECALL_TEI_ENDPOINT` and the
chunker's from `RECALL_LLM_ENDPOINT`, falling back to `127.0.0.1:8080` and
`127.0.0.1:8081`, where a host running a recall stack serves its live
sidecars. With semantic search on, serve's workers and the availability
probe every status and query runs call the chunker whatever the embedder
tier. Every test environment pins both variables to
`testkit.ClosedSidecarEndpoint`, a loopback port that refuses connections at
once:

- `testkit.HermeticRecallEnv(base)` is the one builder of a test-launched
  recall child's environment. It strips the recall tier, sidecar and config
  overrides from `base`, pins both sidecar endpoints closed along with the
  config, secrets and default-state-directory locations, and primes the
  fake embedder tier. Every launcher that starts recall from the test
  process's environment builds on it (testkit's serve and CLI runners, and
  `serveEnv` and `hermeticCLIEnv` in `test/acceptance/`). A launcher appends
  its child's own entries after it (the last entry wins) and never
  re-implements the strip and pin.
- An environment built from scratch (the supervisor harness, the install
  fixture's `make` run) appends `testkit.ClosedSidecarEnv()`.
- The eval harness does not import testkit; its `sanitizedEnv` and the
  planner's `recall` wrapper pin `sidecarpin.ClosedEndpoint` (package
  `testkit/sidecarpin`, which imports nothing), the constant
  `testkit.ClosedSidecarEndpoint` is defined as.
- `cmd/recall`'s `TestMain` pins them for every test in the package and
  every re-exec'd child, and sets the one-shot probe deadline to the
  backstop ([Core principles](#core-principles)).
- Any other test that runs recall code in process (such as
  `serve.OpenRuntime`) calls `testkit.SetClosedSidecarEnv(t)`.

Every launcher checks the child's final environment before starting it,
after every override, with the last entry for a name winning as `os/exec`
applies it: `testkit.CheckSidecarEnv(env)` returns the refusal as an error
and `testkit.RequireSidecarEnv(t, env)` fails the test. It starts no child
whose `RECALL_TEI_ENDPOINT` or `RECALL_LLM_ENDPOINT` is unset, empty, or on
port 8080 or 8081 on any host. A new process-launching helper builds on
`HermeticRecallEnv` (or appends `ClosedSidecarEnv()`) and runs one of these
checks.

recall has no endpoint flag, so the environment is the only way a child
learns a sidecar URL. The exception is `recall supervise run`, which gives
its serve endpoints built from the supervisor config's ports. So the
supervisor harness also refuses a supervisor config (under
`XDG_CONFIG_HOME`, else `$HOME/.config`) that leaves a sidecar port to its
default or puts it on 8080 or 8081, and takes free ports
(`testkit.WithSupervisorFreePorts`). The sole off exemption for these
config-derived endpoints requires **both an explicit `serve.state_dir` and
the production parser's held off snapshot** (`SemanticSearchOff`). The
guard inspects the same validated supervisor-config bytes for the explicit
key; the parser alone interprets `model_config.yaml`. Such a config may
retain default sidecar ports because off serve ignores its sidecar
endpoints. A default-resolved state directory never qualifies: the parent
and child environments may resolve different directories. On, absent-switch,
missing, unreadable or invalid model configs retain the port protection.
This exemption does not bypass the launcher's final-environment
`CheckSidecarEnv`/`RequireSidecarEnv` checks. The respawn-loop kit runs only
the config check, because what it starts passes no sidecar variable on.

A `-tags release` or `-tags integration` build is exempt from the port rule
only (`testkit/sidecar_tier_release.go`,
`testkit/sidecar_tier_integration.go`). Both still refuse an unset or empty
endpoint, so a test in either tier sets both endpoints explicitly. A release
test never hard-codes the real embedder's per-input limit: it reads
`max_input_length` from TEI's `/info` (`testkit.ReleaseTEIMaxInputLength`)
and sizes its inputs from that.

A test that wants a sidecar starts a fake (`testkit.StartFakeTEIServer`,
`testkit.StartFakeLlamaServer`) and sets the variable to the fake's `URL`
after the pin, through `ServeOptions.Env` or `t.Setenv`. With no fake, under
the fake embedder (the harness default) query stays operational and ingest
is down with `availability.ReasonChunkerDown`; under the TEI embedder
`availability.ReasonEmbedderDown` takes both. No test sets either variable
to empty (that restores the production default), and no test binds or dials
port 8080 or 8081.

## Core principles

- **Use the testkit fakes.** Use `testkit` harnesses, the fake embedder
  (`testkit.EmbedderFake`) and real filesystem state directories. The fake
  sidecars' fault controls (outage, health, input limit, overload, hang,
  request logs) are documented on `FakeTEIServer` and `FakeLlamaServer` in
  `testkit/faultsidecars.go`; a full embedder outage is `SetHealthy(false)`
  plus `SetEmbedOutage(true)`, which are independent. To prove an operation
  sends the embedder nothing (as name lookup must), read
  `FakeTEIServer.EmbedRequests()` before and after it. The deterministic
  in-process fake (`internal/embed/fake`) has its own controls; a test
  driving `recall` as a subprocess with `RECALL_EMBEDDER=fake` sets them
  through the `RECALL_FAKE_*` variables
  ([serve.md, Test seams](../operator/serve.md#test-seams)). The fake's package
  comment gives each failure's class and the order of the checks.
  `testkit.StartDegradedDeployment` starts serve in a connector deployment
  with the embedder's `/info` probe off. For Slack creation-wait defaults and
  overrides, see [The Slack harness](../../testkit/doc.go).
- **Bound each Topic acceptance operation from its own start.** Hold
  `t.Context()` across setup, restarts, waits and calls; never share one
  bounded context across them, because earlier work spends later calls'
  allowance. Testkit's one-shot CLI runners bound each child with
  `testkit.SurfaceCallTimeout` (two minutes); MCP runners bound each dial
  and call. `topicStepCtx(t)` (`test/acceptance/topics_identity_test.go`)
  bounds a single operation that has no bound of its own.
  `testkit.SetSurfaceCallTimeout` is for deadline tests only, in serial
  tests with no `t.Parallel` in the test or its ancestors.
- **Wait on an observable condition under a wall-clock deadline.** Block on
  a signal the code exposes, or poll the condition (a flag, a count, a
  snapshot) and fail at a `time.Now` deadline with a message naming what it
  waited for. Never wait by a fixed `time.Sleep`, a fixed count of
  `runtime.Gosched` yields or a fixed number of retries: each is an unstated
  time budget host load uses up. The deadline never reads a test clock, and
  no assertion depends on how long the wait took.
  - **A deadline is a backstop,** a minute, not a second. That covers one a
    harness or test inherits: code built in process that keeps its own
    deadline (serve's 500 ms per availability probe, which a zero
    `Probes.Timeout` selects), or a check that borrows it, makes the outcome
    depend on host speed. Probes that must answer use
    `testkit.ProbeBackstopTimeout` as their `Probes.Timeout` and as the
    bound of their context, which is no sooner than the `Timeout`. Only a
    test of the deadline itself keeps a short deadline, and it asserts the
    timeout result (down, or the `availability.FormatTimeoutReason` form),
    never up or the bare reason. Whether a request waited on a fake's hang
    is read from its `HangWaits()`, not timed.
  - **In-process code gets the backstop through a seam** that sets its
    `Probes.Timeout`. The one-shot commands (`recall query`, `annotate`,
    `status`) open their provider through `openOneshotAvailability`, which
    honours the package variable `oneshotProbeTimeout`; `cmd/recall`'s
    `TestMain` sets it to the backstop, and a test that needs another value
    saves and restores it and stays serial. An in-process serve surface sets
    `Timeout` on the probes `Runtime.BuildAvailabilityProbes` returns.
    In-process code with no seam gets one added, never a re-run loop to get
    past a probe timeout.
  - **A real serve process keeps its 500 ms deadline** and the reason
    precedence (upgrade, database, embedder, chunker; `Aggregate` in
    `internal/availability/aggregator.go`). Its tests read again under a
    wall-clock deadline while any probe shows its timeout form, then judge
    the final sample as read, with exact state, counter and parity
    assertions. The helpers in `test/acceptance/` do this
    (`untilProbesAnswer` and its wrappers, `reasonOrItsTimeout`,
    `queryUntilProbesAnswer`, `loggedQueryUntilProbesAnswer`); their
    comments give the opt-ins (a missing connector or upgrade block, query
    retries) and when each is allowed. Missing-block recovery is only for
    an independently known seeded or held row, never across a real
    transition; persistent absence and wrong counters still fail. Raw
    samples are decoded as JSON objects before retry classification, a
    read or decode error stops at once, redaction checks scan every raw
    sample, and exact log assertions validate every attempt (with capture
    on, a fresh attempt has its own ID and one new log row, and a
    continuation keeps the original ID; with capture off both tables stay
    empty). Shared runners stay single-attempt. For upgrade progress,
    `upgradeProgressHold` holds the second Embed after the first durable
    batch: verify `0 < Done < Total` under that hold, use the pre-flip hold
    for `Done == Total`, and release it only after the terminal assertions.
  - **A window the code's schedule sets is counted from the observed event
    that opens it,** not from the test's action: a relaunch is awaited for
    the logged backoff plus slack from the logged exit, not from the kill.
    "B happens because of A" is checked by the order of the log lines
    recording A and B, never by a latency bound. When an outcome hinges on
    a race the test does not control, read from the log which way it went
    and, after reaping that run, run again with a longer bound under a
    deadline (`startDegradedRun` in `internal/supervise/sidecar_start_test.go`).
  - **When goroutine order is under test and the code exposes no signal,**
    run the test in a `testing/synctest` bubble and step with
    `synctest.Wait` or bubble time, so no step depends on the wall clock.
  - **The `recall mcp-stdio` bridge can answer `recall serve unavailable,
    retrying`** while it dials serve, even with serve up. Acceptance tests
    call tools with `callTool` or `callToolRaw`, which retry on that answer
    for up to a minute; a step that must observe the outage makes exactly
    one call with `callToolOnce`.
- **Surface parity is testable.** A capability change that touches CLI or
  MCP behaviour is exercised through the shared runners, so both surfaces
  are asserted equivalent, not one: the query runners with
  `CheckEquivalence`, the status runners with `CheckStatusEquivalence`, the
  poster and membership runners with `CheckPosterEquivalence` (every
  poster operation, through the `PosterOperations` and
  `PosterParamSpellings` name tables), and the Topic runners
  ([test-writing-topics.md](test-writing-topics.md)). See
  [engineering-best-practices.md, Surface parity](../architecture/engineering-best-practices.md).
- **Ranked pages compared across reads come from a settled serve.** A test
  that compares lexical, semantic or hybrid pages read at different moments
  from running serves (two transports, surfaces or callers, or serves in
  turn on one state dir) starts serve on a state dir with no queued work:
  `prepareSettledStateDir`, or `loadSettled`
  (`test/acceptance/serve_lifecycle_test.go`). `testkit.Load` leaves chunk
  work pending even with `DrainFull`, and a chunk row written into the
  shared `search_fts` shifts BM25's whole-index statistics between reads.
- **MCP wire shape is read off the wire.** The go-sdk client fills in what a
  result lacks, so a test of which fields an MCP result carries reads the
  raw JSON-RPC response (`rawStdioClient` in process, `spawnRawBridge`
  through the real binaries) and checks it against the protocol revision's
  vendored JSON schema in `cmd/recall/testdata/`.
- **Status shapes come from the testkit key sets.** Every new status field or
  block gets its key constants and key sets in `testkit/status_shapes.go`
  and is walked by `CheckStatusEquivalence`; no test asserts a status shape
  ad hoc. Key sets are per caller tier; compose a deployment's extra blocks
  (the Topic block included) with `StatusKeysWith`, never by hand. Open
  mode, refused and undeclared callers never carry the Topic block. A test
  that needs the Topic status read to fail, overrun or panic uses
  `core.SetTopicsStatusHook` and adds no hook of its own.
  - Caller-scoped status is asserted per tier through the status runners'
    caller siblings, usually over `testkit.StartStatusDeployment`; set
    `MatrixOptions.Visibility` explicitly to test membership expiry.
    Admin-only fields are asserted present for admin and absent for every
    other tier, and `StatusScopedKeys` absent in open mode. `lag` and
    snapshot age compare within `StatusAgeTolerance`; every other value
    exactly.
  - A test that compares status read from a running serve on both surfaces
    keeps serve's state still between the reads (a long `cycle_interval`,
    or a cycle held in a long Retry-After wait), or clears every stamp a
    cycle writes before comparing, not only the one seen to diverge.
    For Catch-Up parity, also hold embedding work with the existing fake
    controls; compare progress counts exactly.
  - In process, scope `core.Status` with `core.Deployment.StatusAudience`
    and inject time through `core.Deployment.Clock`. In `cmd/recall`, set
    `statusClock` with `testkit.NewTestClock` after fixture preparation,
    restore it with `t.Cleanup` and keep the test serial. Deadlines still
    use real time.
- **Caller declarations go through the runners.** Never hand-build a
  `--principal` flag, a child environment or the MCP principal header,
  except in a test whose subject is the declaration mechanism itself (the
  flag surface, argv redaction, the bridge's forwarding). Declare the
  caller as a `testkit.SurfaceCaller` on the request, or pass it to the
  runners' caller siblings; inspect a full accepted or refused outcome with
  the raw-outcome runners. The mapping per surface and the redaction
  contract are in the `testkit/surfacecaller.go` file comment.
- **Secrets** follow
  [test-writing-contracts.md, Secrets are generated at run time and never shown](test-writing-contracts.md#secrets-are-generated-at-run-time-and-never-shown).
- **A leak scan masks chance matches first.** Check the field that may carry
  the value first; the masked scan then proves it appears nowhere else. A
  scan for a forbidden value as a plain substring first masks the random or
  growing values that can contain it by chance (a `request_id` UUID, any
  number with more digits than the forbidden one, any path under the
  per-process temp dir), in each form the output holds them. A more
  distinctive seed does not fix this. The mask covers only values that can
  never be the forbidden form itself (`redactionUnrelated` and
  `assertNoRedactedLeak` in `test/acceptance/status_upgrade_redaction_test.go`).

## Repo-specific contracts

The fixture, visibility, secrets, isolation, temp-dir, process, port and
parallelism contracts are in
[test-writing-contracts.md](test-writing-contracts.md). Topic tests also
follow [test-writing-topics.md](test-writing-topics.md).

## Startup schema scaling

`TestServeStartup_ScalesWithOwnerSchemaAndTopicCount`
(`cmd/recall/serve_startup_scale_test.go`) is a serial performance
regression for schema growth before the MCP listener answers, and a narrow
exception to the rule against latency assertions: the large pristine starts
and the steady restart must each fit `4 * small-control duration + 3
seconds` on the same host. It is no general constant-time guarantee and no
permission to time Topic operations. Each launch keeps
`testkit.DefaultReadinessTimeout` (15 seconds), checks that the child owns
the listener and requires a real HTTP response from `/mcp`; no failed
launch is retried and no readiness deadline is raised. Fixtures come from
`testkit/topic_read_fixture.go`; fixture creation and shutdown are outside
the timer. Business data is compared with `ReadTopicStartupDataSnapshot`,
which lets background embedding advance.

```sh
go test ./cmd/recall -run '^TestServeStartup_ScalesWithOwnerSchemaAndTopicCount$' -count=1 -v -timeout=4m
```

### Repeated measurements

The `startupmeasure` build tag adds two serial diagnostics in
`cmd/recall/serve_startup_measure_test.go`, which ordinary runs skip:
`TestServeStartupMeasure` (pristine launch plus steady restart per
iteration) and `TestServeSQLiteOpenMeasure` (connection and schema
initialization alone, no latency assertion). Both require
`STARTUP_ARTIFACT_DIR`, a private evidence directory you create and remove
once the evidence is captured
([engineering-best-practices.md, Requirement A](../architecture/engineering-best-practices.md#requirement-a--delete-test-artifacts-once-no-longer-needed));
`STARTUP_FIXTURE` selects `owners` (default), `list` or `small`, and
`STARTUP_PROFILE=1` adds child CPU profiles.

On Linux, pin four CPUs from the current affinity and use the same set for
every comparison:

```sh
startup_artifacts=$(mktemp -d)
env STARTUP_ARTIFACT_DIR="$startup_artifacts" STARTUP_FIXTURE=owners GOMAXPROCS=4 \
  taskset -c 0-3 go test -tags startupmeasure ./cmd/recall \
  -run '^TestServeStartupMeasure$' -count=20 -v -timeout=25m > "$startup_artifacts/run.log" 2>&1
```

Run it again in a separate evidence directory under controlled load (two
owned, bounded CPU burners on the same CPUs, stopped and reaped after), and
run `small` and `list` in both modes. Record the command, revision, bundle
hash, environment, affinity, CPU quota and load counters with the logs.
Each start logs `STARTUP_METRIC` JSON; summarize each mode and phase
separately (count, min, median, p95, max, timeouts), keep raw failures, and
never replace a failed sample with a relaunch. For connection measurements,
run `'^TestServeSQLiteOpenMeasure$'` with `-count=1` and read its
`STARTUP_SQLITE` lines. `RECALL_TEST_STARTUP_SQLITE_WASM` selects a WASM
file for a test child only, to show the regression detects an
unpatched source rebuild
([internal/sqlitewasm/README.md, Rebuild and verify](../../internal/sqlitewasm/README.md#rebuild-and-verify));
`TestServeStartupMeasure` refuses it.

## Running

Each full untagged or integration run should finish within 15 minutes of
run time. The longer `go test` timeouts below are hang backstops, not runtime
budgets.

Before `make release-validate`, complete the
[PID-namespace check](../release.md#2-validate-that-exact-commit).

```
go build ./... && go vet ./...   # compile and vet
go test ./...          # unit + untagged acceptance; no sidecars needed
go test -tags integration ./...  # live llama-server probes; set RECALL_LLM_INTEGRATION_URL
make fmt-check          # fail if any Go file is not gofmt-clean or does not parse, repo-wide
make release-validate  # release-tagged suite; requires real TEI + llama-server
```

`go test ./...` includes a repo-wide gofmt check, and `make fmt-check` is the
standalone always-fresh gate. See
[engineering-best-practices.md, Formatting](../architecture/engineering-best-practices.md)
for how the two mechanisms work and the test-cache caveat.

Before a long suite (acceptance or eval), check free space first — `df -h
"$HOME"`. Below ~8 GB free, clean your own stale `recall-*` scratch (never
`$TMPDIR/recall-tmp`, whose instances belong to running test processes;
dead ones are reaped automatically) or stop and escalate rather than
running; see
[engineering-best-practices.md, Test artifact & disk hygiene](../architecture/engineering-best-practices.md).

### Container runner

`deploy/jobsched/untagged/Dockerfile` and `run-suite.sh` provide a generic
runner for the untagged suite. Build from a self-contained clone with its
own `.git` directory and full history, because host-neutrality checks scan
tracked files and commit messages:

```sh
docker build -t recall-untagged -f deploy/jobsched/untagged/Dockerfile .
docker run --rm --network none recall-untagged
```

Both job images use Go 1.26 and a non-root user. Building downloads
dependencies; running needs no network. The shared
`deploy/jobsched/go-mod-download.sh` retries `go mod download` up to five
times, waiting 2, 4, 8 and 16 seconds after failures. It logs each failure
and preserves the final download's exit status if retries run out.
`GO_MOD_DOWNLOAD_ATTEMPTS` and `GO_MOD_DOWNLOAD_BACKOFF_SECONDS` override
the attempt cap and initial delay when running the script directly (tests
use stand-in commands to avoid network access and real waits).

The untagged runner executes `go test -json -count=1 -timeout 45m ./...`
and `make fmt-check`. The last line reports `RECALL-SUITE: PASS` or
`RECALL-SUITE: FAIL` with package counts and failure details; exit status is
0 for a pass and 1 for a failure.

`deploy/jobsched/integration/Dockerfile` runs the tagged suite against a
scratch llama-server on container loopback. It pins llama.cpp's CPU build
to `b11026` and Qwen2.5-0.5B-Instruct Q4_K_M to Hugging Face revision
`9217f5db79a29953eb74d5343926648285ec7e67`, verifying both downloads with
SHA-256. Build it from the same clone-root context, with
`-f deploy/jobsched/integration/Dockerfile`. The runner starts the server,
waits for health, sets `RECALL_LLM_INTEGRATION_URL`, runs both live probes
verbosely, then runs `go test -json -count=1 -timeout 60m -tags integration ./...`.
`RECALL_SUITE_TIMEOUT` overrides that timeout. Its last line is
`RECALL-INTEGRATION: PASS` or `RECALL-INTEGRATION: FAIL` with package counts
and failure details; exit status is 0 or 1 respectively. Setting
`RECALL_GATE_PROBES_ONLY=1` checks only the probes and emits no gate verdict.
The [integration runner recipe](../../deploy/jobsched/integration/README.md)
creates a clone and prints a scheduler submission command.

For selected integration tests, append `--run PATTERN`, repeated `--package
PACKAGE` options, or both to `make-context.sh`. A pattern alone searches
`./...`; packages alone run every test in those packages with the integration
tag. `--count N` repeats selected tests (default 1). These jobs are named
`recall-integration-targeted-<sha>`, run only the selection against the scratch
server, and finish with `RECALL-INTEGRATION-TARGETED: PASS` or
`RECALL-INTEGRATION-TARGETED: FAIL; go test exit N`, preserving Go's status.
They use the same timeout override, skip the fixed probes and ignore
`RECALL_GATE_PROBES_ONLY`. A targeted pass does not satisfy the full integration
gate; omit selection options to retain the full suite and its verdict.

Both full runners print a compact TSV block between
`RECALL-TEST-TIMINGS-BEGIN` and `RECALL-TEST-TIMINGS-END` in `run.log`,
before the final verdict. `jobsched results <job-id>` locates the log.
Columns are `seconds`, `result` (`pass`, `fail`, `skip`), `package` and `test`,
with one row per completed test/subtest in completion order. These are Go's
reported elapsed durations: parents include synchronous subtest execution
but exclude waiting for parallel children. Do not sum overlapping rows.
An interrupted test has no completion row.

During a full run, `RECALL-TIME` lines report completed-test timings with
the same columns, while package progress and failure diagnostics remain
live. These short records preserve partial timing evidence if a job is
killed before its verdict. The final block consolidates those interleaved
records into one table for reading or copying; it repeats their timing rows.
Passing tests' verbose logs stay hidden.

Go writes JSON to a regular file in a private temporary directory that an
independent observer follows. Observer or log-write failure cannot close
Go's output destination or replace its exit status; it still fails the
runner verdict. The runner waits for Go, then finishes the observer and
prints the verdict. Temporary logs are removed on normal exit. Targeted
runs keep their existing verbose output.

Live integration and release validation remain separate required checks
in their applicable gates; an untagged pass proves neither.

The separate [cgroup regression recipe](../../deploy/jobsched/cgroup/README.md)
checks manual and desktop starts against real `cgroup.kill` with stand-in
systemd clients, plus the degraded fallback. It needs writable cgroup v2
and runs only in its container as PID 1. It does not validate a real systemd
user manager; its README states the fixture's limits.
