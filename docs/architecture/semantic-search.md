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

## Semantic Catch-Up

Semantic Catch-Up bounds progress over stored work when semantic search is
turned back on. It is distinct from connector-history catch-up and
embedder-outage draining. Existing workers keep their priorities, failure
policies, gates and upgrade holds; the accounting changes no switch, model,
upgrade row, stored content or connector cursor. A confirmed message refusal
counts as finished under the [worker's failure policy](ingester-chunk-worker.md#failures-and-retries),
so it does not keep Catch-Up open.

### Record and counted units

`internal/store/semantic_catch_up.go` owns the `semantic_catch_up` singleton
(`id = 1`):

| Field | Meaning |
|-------|---------|
| `last_start_off` | An accepted off start awaits on-start entry |
| `catch_up` | An episode is active |
| `work_cap` | Inclusive `pending_work.id` cap |
| `value_cap` | Inclusive `topic_values.value_number` cap |
| `total` | Carried completion credit plus outstanding units at entry |

Each write ensures the schema inside its own `IMMEDIATE` transaction;
there is no numbered migration. Reads never create or migrate it. A missing
table or row means no Catch-Up, the last start was on, and zero caps/total.

`remaining` sums two kinds of outstanding unit:

- **Message jobs:** `embed`, `chunk`, `edit-propagate` or `delete-propagate`
  rows with `id <= work_cap`, in `pending` or `in_progress`.
- **Topic values:** stored rows with `value_number <= value_cap`, no recorded
  vector under any model (`vector_model IS NULL`), `failed = 0`, and not
  finally non-live under `topicValuePurgeSQL` in `internal/store/topic_live.go`.

This is the shared purge rule: a [non-live value](topics-storage.md#11-liveness)
is final when no `staging` stage protects its addition, removal or collapse.
It then counts as finished
before cleanup physically deletes it. Additions protected by a staging
stage count from storage; embedding still waits for publication. Publication
does not add a unit, and abandoning an addition's stage finishes it without
waiting for physical cleanup. Unpublished or abandoned removal/collapse
marks do not finish an otherwise live value; clearing those marks cannot
raise `remaining`.

`countSemanticCatchUp` is the single count definition for entry, end
rechecks and both snapshot readers. `ReadSemanticCatchUp` returns the record
and both counts in one read-only snapshot regardless of the active flag;
status's `ReadSemanticCatchUpStatus` skips counts when inactive. Neither read
ends an episode.

Both IDs are never-reused `AUTOINCREMENT` values. Propagation jobs count at
entry, but their later embed/chunk children above the caps drain as ordinary
work and may outlast Catch-Up.

### Off starts and entry

After the unfinished-upgrade refusal check above passes, an off start sets
only `last_start_off`, preserving any episode. Off admits neither entry nor
end rechecks. The common on-start entry point follows
[startup routing and Topic model settlement](model-upgrade.md#2-startup-routing),
before the MCP host starts; an entry error prevents host startup.

With `last_start_off` clear, entry leaves the record unchanged, so an
interrupted episode continues under its caps. Otherwise, one read
transaction reads the record, the two table `MAX` values (zero for an empty
table), and outstanding counts under the old and new caps. From that
snapshot:

- Carried credit is `max(prior total - old remaining, 0)` for an active
  episode, otherwise zero.
- The new caps are the table maxima; `total` is carried credit plus new
  remaining. `catch_up` is set only for positive new remaining, and
  `last_start_off` is cleared.

A separate short `IMMEDIATE` transaction compares the entire record and
writes only if it still matches. A changed record restarts entry from a
fresh snapshot. All counts and maxima stay outside the write lock, so work
can complete concurrently without losing credit; later births stay outside
the captured caps. Failure or a crash before commit leaves entry pending.
This same rule extends an episode after another off/on cycle.

### Ending and shutdown

`Runtime.StartSemanticCatchUp` admits the recheck loop only after entry
succeeds. While on and active, it counts in a read transaction. Positive
remaining changes nothing; zero permits a short `IMMEDIATE` transaction to
clear only `catch_up`, provided the record is still active and its caps and
`total` match the snapshot. The current off flag is preserved. A changed
episode waits for a fresh recheck; count/write errors retain the record and
are retried, never treated as zero.

**Cancelled-upgrade limit.** A cancelled model upgrade's vector-deletion pass
can clear a live value's recorded vector. That value is outstanding again
until ordinary embedding replaces it, so `remaining` can rise within fixed
caps, even after a zero recheck. Clearing the vector does not reopen an
ended episode.

The loop stops when inactive, without further work-table reads. Its
cancellable `worker.Clock` wait reuses
`worker.DefaultTopicCleanupPollInterval` in `internal/serve/runtime.go`.
`Runtime.Close` cancels and joins it before closing the store, including on
startup failure. This loop accounts for work; it claims or processes none.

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
