# Semantic search

## Semantic search switch

The operator owns `model_config.yaml`; its keys, defaults and config
refusals are in [setup](../operator/setup.md#2-model_configyaml).
`config.ReadModelConfig` is the single strict, parse-only reader. It returns
the switch and validated model ID without probing, opening the database or
writing. `LoadModelConfig` composes it with `ProbeModelConfig`; off accepts
a nil prober and never calls a supplied one. The shared lenient wrapper,
`config.ReadSemanticSearch`, returns on for a missing, unreadable or invalid
file. One-shot query, status and annotate use this lenient reader.
`internal/config` stays independent of backend packages, so a supervisor
limited to config and standard-library imports can use the same reader.

Serve takes one strict snapshot at startup step 3, after connector and Topic
config validation. It passes the switch to `serve.OpenRuntime` through
`WithSemanticSearch`; `Runtime.SemanticSearchEnabled()` exposes the held
value for the process lifetime. Runtime construction, worker selection and
availability setup use that value without rereading the file.

For an off start, `OpenRuntime` first opens the database read-only and uses
the canonical upgrade-state reader. An absent database, table or row means
no upgrade; legacy rows still expose an unfinished upgrade, and read
failures stop startup. An unfinished upgrade produces the
[runbook refusal](../operator/upgrade-and-availability.md#turning-semantic-search-off-during-an-unfinished-upgrade)
before a writable open, migrations, deployment-latch writes or queue
changes. SQLite may create empty WAL/SHM companions during a read-only open;
the check changes no database contents or schema.

Off bypasses `DecideStartup` and all model routing, including first-run
initialization, upgrade entry/resume/cancel and orphan-vector cleanup. No
upgrade-state row is written or cleared. This startup path preserves the
active message model, current Topic model, stored vectors and chunks.
Neither the binding nor the runtime resolves, probes, waits on or calls an
embedder or chunker; availability setup also skips sidecar health-client
construction.

Worker selection while off:

- **Disabled:** embed, chunk, summary and Topic embed workers. Topic model
  reconciliation and the Topic embedding subscription are skipped too.
- **Retained:** edit- and delete-propagate workers, Topic clean-up including
  its expired-lease sweep, Topic vector passes and connector loops.

Propagation starts when the runtime opens. After deployment and availability
setup, serve starts connectors and then the retained Topic background work.
Those workers keep their usual maintenance effects: propagation and Topic
clean-up/passes can still change or delete affected chunks and vectors.

Item inserts and edits continue enqueuing `embed` and `chunk` work, which
remains durable while its workers are disabled. Migration
`021_pending_kind.sql` adds
`pending_work_kind_ready(kind, status, enqueued_at, id)`: per-kind claims
seek directly to eligible work in FIFO order, so propagation does not walk
older embed/chunk rows. The same index covers per-kind grouped counts.

## Availability and status

The off choice is explicit in `availability.Probes` and its query verdict;
it is independent of a nil sidecar, which still means an outage while on.
The pure `availability.Aggregate` rule ignores both sidecar outcomes while
off. Upgrade takes precedence over database failure; otherwise query is
operational and ingest depends on its source and connector health. The
ingest write gate still refuses only upgrades. Status, query admission and
the ingest gate consume this shared availability computation.

Resident probes use the runtime's held startup switch. One-shot availability
holds one invocation snapshot; query passes that same value to its inference
setup and availability provider. Off skips sidecar client/endpoint resolution
and probe calls, including invalid sidecar environment overrides, while
retaining database and upgrade checks and applicable status reads.

`core.ServedQueryModes` is the common rule for query admission and the modes
status lists: operational off serves browse and lexical in every deployment;
database or upgrade refusal serves none. Query admission still runs after
caller checks, validation, cursor decoding and effective-mode resolution,
so frozen semantic/hybrid continuations also refuse. It uses
`availability.ReasonSemanticSearchOff` without changing the query pipeline
or substituting a mode.

Status derives served modes before audience scoping can return for open
mode. The optional off block survives every audience and admin-field
withholding, even with no modes served. Both surfaces render this shared
status; `CheckStatusEquivalence` compares block presence, state and reason
exactly. Omitting the block while on preserves existing output bytes.
See the [availability contract](../operator/availability.md#semantic-search-off)
and [status shape and order](../reference/status.md#semantic-search-off).
