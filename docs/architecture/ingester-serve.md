# Ingester: connector configuration and connectors in serve

Part of the ingester architecture ([ingester.md](ingester.md)): how `connectors.yaml` is
loaded and checked (§1h), and how serve runs instances and status reports
them (§1j).

---

## 1h. Connector configuration

The field-by-field schema is in
[connectors.md](../operator/connectors.md). This
section covers the invariants the loader in
[`internal/config`](../../internal/config/connectors.go) enforces.

### Where it lives and when it is read

- **One file, one path helper.** It sits at the state-directory root beside
  `model_config.yaml`; `config.ConnectorsConfigPath` is the only place its
  path is spelled.
- **One loader.** `config.LoadConnectorsConfig` reads, validates and applies
  the name-permanence check; every caller uses it, so serve and the CLI
  cannot disagree.
- **Read at start, not watched.** Serve reads it when it starts and a
  one-shot command on each invocation; an edit reaches serve only after a
  restart.
- **An absent file is not an empty one.** No file means no instances and
  every default, unless the database already holds instance data;
  `ConnectorsConfig.Present` tells them apart.

### The cycle settings

`cycle_interval` is the runner's interval (start to start);
`backfill_budget` and `poster_refresh_period` become `connector.Settings`.
The loader checks these settings against each other and against
`visibility.yaml`'s `membership_max_age`, which governs read-path freshness:

- **The budget is positive and below the cycle**, or backfill could fill
  every cycle. Unset, it defaults to half the effective interval, so changing
  only the interval keeps it valid.
- **The cycle is at least 1s**, so a mistyped interval cannot re-read every
  source continuously.
- **The cycle is below the effective membership max age** (15 minutes when
  unset): [read-path-visibility-modes.md, The cross-file rule](read-path-visibility-modes.md#the-cross-file-rule).

Cross-value checks run only when every value is otherwise valid.

### Instance names are permanent

An instance's name is the `source` of every item it ingests and the prefix of
every poster ID and conversation reference it creates, so renaming it would
orphan that data. Once the database holds instance data for a name, the file
must keep an entry for it: a missing file, or a file with no entry for it, is
invalid. Retiring means `enabled: false`, and the error says so.

**Instance data** is any connector item (through `connector_items`), poster
or membership of that instance; legacy Slack items never count. The probe
(`core.InstanceDataStateDir` over `store.InstanceDataNames`) lists distinct
item sources, skips any that is not a valid instance name (so `slack` is
never scanned), and checks each for a connector item; every poster and
membership instance counts. It opens the database read-only and never
migrates or creates it, so a caller can decide before anything is written. A
read-only open can leave empty `-wal`/`-shm` files beside an existing
database, so "nothing written" means the database file's bytes and
`user_version` are unchanged. A missing database, or one older than the
connector tables, holds no instance data.

**`slack` is reserved** because it is the legacy items' `source`
([ingester-persistence.md §1b](ingester-persistence.md#instance-names)); a `kind: slack` instance
still takes another name, such as `work`.

### Config errors never echo a value

A config error names the file, the kind of problem and, where it applies,
the schema key (`instances[1].name`) and 1-based line. It never carries a
value from the file (configured value, typed key, YAML fragment or parser
message). The only name it may carry is a name-permanence error's instance,
which comes from the database.

- **One problem per file**: the highest-precedence kind first, then the
  earliest position (line, then column; no line sorts last). Name permanence
  runs last, on an otherwise valid file.
- **One formatter**, `config.FormatConnectorsConfigError`, so every surface
  shows the same words.

---

## 1j. Connectors in serve

The scheduler is in [`internal/serve`](../../internal/serve/connectors.go);
the health read and ingest-path rules are in
[`internal/availability`](../../internal/availability/aggregator.go).

### What serve runs

Connectors run with semantic search on or off. Off startup and its worker
selection are in [Semantic search switch](semantic-search.md#semantic-search-switch).

- **One loop per enabled instance**, from the configuration loaded at start,
  each the runner's own loop with the configured `cycle_interval`,
  `backfill_budget` and `poster_refresh_period`. **Disabled instances** count
  toward the deployment
  mode ([read-path-visibility-modes.md, The modes](read-path-visibility-modes.md#the-modes))
  but never run and never show in health.
- **One shared Slack authentication window.** The scheduler creates it on
  its final injected clock and passes the same handle to every Slack
  connector and its client. Its history survives rebuilds after failed
  starts, loop errors and recovered panics; separate schedulers have
  independent windows. Only `auth.test` uses it; admission is described in
  [the Slack client design](ingester-slack.md#one-client-counted-and-paced).
- **Messages pass the ingest gate**: every loop emits through serve's one
  sink ([ingester.md §2](ingester.md#2-the-upgrade-window)).
- **Start and stop order.** Serve resolves the deployment, builds the status
  probes and binds the ingest gate before the scheduler starts, so no cycle
  can emit before the gate exists, on the normal, upgrade and semantic-off
  paths alike.
  Each started instance logs
  `recall serve: connector instance "<name>" (<kind>) started: cycle interval <d>`.
  Topic background work starts after the scheduler and, while on, routing
  ([topics-storage.md, The current Topic model](topics-storage.md#the-current-topic-model)).
  On shutdown serve first waits for any upgrade engine (below); then the
  runtime's started workers stop in reverse start order within the per-worker
  stop budget: the Topic embed worker, the vector-pass worker, the Topic clean-up
  worker ([topics-remove-cleanup.md §20](topics-remove-cleanup.md#20-clean-up-and-the-expired-lease-sweep)),
  then the scheduler, before the chunk and embed workers.
- **One embedder gate.** The runtime creates serve's embedder gate when it
  opens, before any worker starts, whether or not an embedder resolves. With
  semantic search on, the embed worker, chunk worker, upgrade engine's
  re-embed loop and coverage check ([model-upgrade.md §4](model-upgrade.md#4-the-upgrade-engine))
  and the Topic embed worker share it. The tier-2 Resolver, the summary
  worker, query embeds and availability probes never pass it (TEI
  availability uses metadata without inference:
  [topics-search.md, Query embedding and refusals](topics-search.md#query-embedding-and-refusals)).
  A batch waiting when its context is cancelled returns at once with the
  context's error, so the gate never delays shutdown and is never an upgrade
  halt. Stretches, admission, concurrency and wait bounds are in
  [topics-embedder-gate.md](topics-embedder-gate.md#the-embedder-gate).

### Isolation and restart

Each instance runs in its own goroutine, so one instance's failure or panic
never reaches another. `RunAll` is not used, because it recovers no panic.

- **A panic** while building or running an instance is recovered. The first
  logs a stack (`recovered panic`); later ones produce counted summaries at
  most once a minute per instance for the scheduler's lifetime, under the
  probe logging policy
  ([availability.md, Status is always responsive](../operator/availability.md#status-is-always-responsive)).
  Rebuilding or resetting the delay never renews the stack allowance.
- **Panic retries** wait `cycle_interval`, doubling on consecutive panics up
  to `max(cycle_interval, 5m)`. An attempt that returns without panicking, or
  runs at least that cap before panicking, resets the delay; retry sleeps and
  health writes do not count toward that time.
- **Ordinary build and loop errors** are logged and retried after one
  `cycle_interval`. Every retry builds a fresh connector and runner; shutdown
  cancels retry waits.
- **Every recovered panic attempts durable `internal` health** through core,
  even when its log is suppressed. The write keeps the successful-cycle and
  poster-refresh times, Credential reports, the Tenant and purge state.
  It clears the detail and rate-limited flag; panic values and stacks never
  reach health. Write errors are logged only with an allowed panic diagnostic, as
  `recall serve: connector instance "<name>": panic health write: <error>`;
  the runner's own failed health writes as
  `recall connector: instance "<name>": <error>`.

### Health is durable state

Each instance's health is the `connector_health` row its cycle or panic
recovery writes. Status reads health, Credential reports, Tenant and purge in
[one store snapshot](ingester-persistence.md#credential-tenant-and-purge-schema-022)
on every call, without caching them in serve. Purge scalars use that same
read-only transaction, with no independent purge read or lifecycle write on
status. Resident `recall_status` and one-shot `recall status` use the same durable
state and scoping; the CLI can
read it while serve is down. The connectors block's fields and rendering are in
[status.md, Connector deployment status](../reference/status.md#connector-deployment-status).
Its design rules:

- It lists enabled instances, sorted by name; one with no health row yet shows
  its name and whatever configured, counted or bound values it has. A Tenant
  bound before the first health write appears even without Credentials; a
  stored purge is also preserved before health exists.
- The `malformed_source` line is parsed from the stored detail by
  `ingest.HealthDetailLine`, beside the function that writes it; the detail
  text itself is not shown.
- Thread horizon, re-read window, rescan window and period come from the
  loaded configuration (`ThreadWindows`, `RescanWindows`), not durable state,
  so after an edit without a restart one-shot status shows the new values
  while serve still shows, and runs with, the old ones.
- Credential reports from the snapshot and request counts from
  `connector_credential_request_counts` (on the status call's clock) join by
  instance and Credential to the configured names from `CredentialNames()`.
  Names appear in configuration order even before any health, report or count
  row exists; obsolete names affect neither details nor aggregate counts.
  Slack returns all configured Reader Keys in `readers` order, JSONL none.
  Like thread windows, these names are captured at serve startup; one-shot
  CLI status reloads its own configuration.
- Purge applicability comes from the source-neutral config accessor
  `TakesCutoverPurge()` (Slack true, JSONL false), independently of health,
  Tenant or Credentials. It is captured with the configured windows and names,
  separately from the runner's `ExhaustiveLister` opt-in. An applicable instance
  without a purge record shows `pending`; status does not create one. Purge
  status adds no health or ingest-operationality rule. Fields and presence are
  defined in the [purge contract](../reference/status.md#cutover-purge).
- It carries no conversation identity. Credential reports can identify
  posters; a Tenant identifies the source account.
  Only core's scoped admin result exposes these details and the purge block,
  under the shared [field policy](read-path-visibility.md#9-status).
- It is omitted in open mode, under a config error (mode `undetermined`),
  with no enabled instance, and when the health read fails.

### Status rows are durable state

In a connector deployment status also shows one row per conversation, read on
every call from durable state in one statement and one snapshot
(`store.ConversationStatusRows`), so both surfaces agree, even with serve
down. A row combines the conversation (reference, name, kind), its ingest
state (backfill, last sync, last error class, fetched count), its membership
snapshot state (last attempt's result, time and class; last success, its
completeness and age) and its stored-item count from
`item_conversation_counts`
([read-path-visibility.md §5](read-path-visibility.md#restricted-browse-migration-010)).

- **Only included conversations** have rows, sorted bytewise by reference.
- **State rows are created lazily**: no ingest state reads as never synced,
  backfilling, no error, fetched 0; never snapshotted reads as `never`.
- **Fetched versus stored is the backfill completeness check**: once backfill
  is complete they agree unless something was lost.
- **Admin's `lag`** is the time since the newest stored message, null when
  none.

Which rows and fields a caller sees is decided by caller-scoped status
([read-path-visibility.md §9](read-path-visibility.md#9-status)); the read
takes the caller's store restriction, so it never returns a conversation the
caller's message reads cannot reach.

### The ingest-path rules

In a connector deployment, each enabled instance makes the ingest path
`not_operational` at the first matching rule:

1. **Its recorded instance state is `auth`.**
2. **At least one configured Credential has a recorded Failing state, and
   every other configured Credential is Failing or `duplicate`.** An
   unrecorded state blocks this rule; an empty list or only duplicates cannot
   meet it. It applies regardless of recent success.
3. **It has no recorded successful cycle, or the last success is more than
   5 minutes before the status call.** Exactly 5 minutes is within the
   window; there is no startup grace.

Rule 2 uses stored reports until a later cycle replaces them with reports
that no longer qualify. Rate marks, recovered-panic writes and auth waits
preserve those reports. Instances without Credentials, including JSONL,
can meet only rules 1 and 3. `degraded`, backfill and `rate_limited` alone
never count: a recent successful partial failure stays operational.
Disabled instances are ignored.

This computation precedes admin-only scoping and feeds the shared core
status for CLI and MCP, giving every audience the same ingest verdict,
including in disabled mode. Exact texts are in
[Reason strings](../operator/availability.md#reason-strings).

- **Choosing the reason.** The existing conditions (upgrade window,
  database, embedder, chunker, no ingest source) take precedence; then the
  first instance by name, using the rule order above.
- **A failed health read** (error, timeout or panic) omits the block and,
  unless another condition holds, reports `connector health unavailable`.
- **The 5-minute window is fixed**, so with a `cycle_interval` of 5 minutes
  or more a healthy instance reads not operational between cycles.
- **Status only.** The query and ingest refusal gates never read connector
  health, so a failing instance never refuses a query, an annotate or another
  instance's messages. Only an upgrade closes the ingest write gate.

### The ingest-source signal

The deployment has an ingest source when at least one instance is
configured, enabled or not (`availability.Probes.IngestSourceConfigured`).
Without one, status reports the ingest path not operational with
`no ingest source configured`: in open mode, in a latch-only connector
deployment ([read-path-visibility-modes.md, The latch](read-path-visibility-modes.md#the-latch)), and under a
config error. The signal does no I/O and takes the last slot of the
aggregator's precedence; the connector rules never replace it. Serve and
one-shot status apply the same rule; reason strings and order are in
[availability.md, Reason strings](../operator/availability.md#reason-strings).

### Serve posture: the store closes after its writers stop

On the upgrade path the upgrade engine (`upgrade.Run`) writes into the store
but is not a runtime worker, so `Runtime.Close` does not stop it. One
teardown (`runtimeTeardown` in [`serve.go`](../../cmd/recall/serve.go))
handles every exit (a signal, a failed upgrade, the host returning, a startup
error):

1. Cancel the run context.
2. Wait for every tracked writer (on the upgrade path, the upgrade engine).
3. Close the runtime: workers stop in reverse start order, then the store
   closes.

Successful store close waits for database/sql-owned rollback cleanup to release
every pooled connection. After `db.Close`, this can add up to five seconds to
teardown, independently of the cancelled run context. A pool-drain timeout
returns an error with the pool still closing; it refuses new work while its
remaining connections finish closing.

Each writable connection clears any interrupt left by a cancelled operation
before closing, so SQLite can perform its final WAL checkpoint. This also
covers connections the pool discards before store shutdown.

The writer wait is bounded by the shutdown grace (30 s), shared with the drain
after a signal; a second signal ends the drain but not the wait. A writer still
running then is left behind, the store closes anyway, and serve names it in
one stderr line, on every exit that leaves one:

```
recall serve: <names> still running at shutdown grace; closing store anyway
```

`<names>` joins writer names with ` and ` (`upgrade engine` is the one
tracked). Serve then exits non-zero, with
`graceful shutdown exceeded <grace>; forcing exit` unless something else
already explains the exit. The cut-short upgrade resumes at the next start
([upgrade-and-availability.md, Resume after interrupt](../operator/upgrade-and-availability.md#resume-after-interrupt)).
Rationale: a write racing the close fails with a closed-database error rather
than ending on cancellation, and a wedged writer cannot hold the process.
