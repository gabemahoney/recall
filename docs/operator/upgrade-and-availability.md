# Upgrade Runbook and Availability Semantics

This document covers two tightly coupled topics:

1. **Upgrade runbook** — how to change the embedding model.
2. **Availability semantics** — how to interpret `recall status` output
   and what each failure condition means.

The upgrade process drives the most complex availability state, which is why
the two topics are combined here.

---

## Part 1: Upgrade Runbook

### What a model upgrade does

Switching the embedding model requires re-embedding every item and chunk in the
database under the new model. `recall` handles this automatically on startup:
it compares the `model_config.yaml` against the recorded active model in the
database and enters upgrade mode when they differ.

During the upgrade window, both the query path and the ingest path are
`not_operational`. All queries and ingest calls are refused with the reason
`upgrade in progress: re-embedded X of Y`. The Slack tail disconnects for the
duration. Progress is visible via `recall status` (CLI) or `recall_status` (MCP).

### Preconditions

Before starting an upgrade:

- The supervisor and all three children are running (see the
  [health check](setup.md#health-check)).
- The new model is in the embedder's hub cache. Put it there the way
  [provisioning step 1](setup.md#step-1-embedding-model) does, with the new
  hub ID and that step's disk pre-flight. The new model must produce
  1024-dimensional vectors (see case (iv) under
  [Configuration refusal cases](#configuration-refusal-cases)).
- Run `make release-validate` now. Record the result. You will re-run it after
  the upgrade to confirm correctness.

The supervisor launches the embedder; never stop or start a sidecar by hand.

### Step 1 — Edit `model_config.yaml`

In the state directory, update `embedding_model` to the new model's hub ID:

```yaml
embedding_model: <new hub ID>
```

The value must equal the `embedder.model_id` you set in Step 2, which the
embedder reports from its `/info` endpoint (see
[Model identity](setup.md#model-identity)). The comparison is byte-for-byte.

### Step 2 — Point the supervisor at the new model

In `supervisor.yaml` (see the
[supervisor config](setup.md#config-file)), set `embedder.model_id` to the
same hub ID. Change `embedder.model` too if the new model sits in a
different hub cache root.

### Step 3 — Restart the supervisor

The supervisor reads `supervisor.yaml` only when it starts, and
`recall supervise restart embedder` does not re-read it. Stop the supervisor
and start it again (see
[Start, stop and restart](setup.md#start-stop-and-restart)):

```
recall supervise stop
~/.local/bin/recall-supervise-start
```

The supervisor launches the embedder with the new model, then the chunker,
then `recall serve`. When serve starts:

1. `model_config.yaml` is read and the embedder is probed.
2. The active model in the database is compared to `model_config.yaml`.
3. Mismatch is detected automatically — no additional flag or command is
   needed.
4. `recall serve` logs a startup routing decision to stderr, which the
   supervisor writes to `serve.log` (see [Logs](setup.md#logs)):
   ```
   recall serve: startup routing: upgrade required (old="<old>", new="<new>"); will run upgrade engine concurrently with host
   ```
5. The MCP surface starts immediately and responds to status queries
   while the upgrade runs in the background.

Then run the [post-provisioning check](setup.md#post-provisioning-check):
the embedder must report the new hub ID.

### During the upgrade window

While the upgrade is running:

- Both paths report `not_operational`.
- **Queries** on both surfaces (CLI, MCP) are refused with the
  reason: `upgrade in progress: re-embedded X of Y`
- **Ingest calls** (annotate) on both surfaces are refused with the same
  reason string.
- **Status** always answers regardless of path state. Monitor via the CLI:
  ```
  recall status [--state-dir <path>]
  ```
  or the equivalent `recall_status` MCP tool against a running `recall serve`.
  Progress is shown as `upgrade: re-embedded X of Y`.
- **Standalone CLI** — a `recall query` or `recall annotate` launched in
  a separate terminal while `recall serve` is running the upgrade in another
  process will also refuse with the upgrade reason. The upgrade gate is
  enforced against durable database state, not against the live process.
- **Slack tail** — disconnected for the duration of the upgrade window. On
  reconnect after the upgrade completes, the gap-repair pass runs automatically
  and fills in any messages that arrived at Slack during the outage.

Expected downtime is proportional to corpus size and backend throughput.

### Completion

When the upgrade completes:

- `recall serve` logs:
  ```
  recall serve: upgrade complete; releasing Slack tail
  ```
- Both paths return to `operational`.
- The Slack tail reconnects and runs gap repair.
- Old-model vectors are deleted from the database.
- After this point, no query can be satisfied by an old-model vector.

### Step 4 — Run release validation

```
make release-validate
```

All release-tagged acceptance tests must pass before the deployment is
considered valid. A failing test means the new model's vectors do not satisfy
the corpus-level quality requirements.

---

## Resume after interrupt

If `recall serve` is stopped mid-upgrade:

- The durable upgrade-state row persists in the database.
- On the next `recall serve` startup, the routing decision is:
  ```
  recall serve: startup routing: resume interrupted upgrade (in-progress, done=N, total=M, ...)
  ```
- The upgrade resumes from the recorded progress (not from zero).
- The service stays offline (`not_operational`) until the upgrade completes.

This holds across any number of restarts. The operator does not need to take
any additional action; just restart `recall serve`.

---

## Configuration refusal cases

`recall serve` exits non-zero (without touching the database) in these cases
(see also [operator setup guide §2](setup.md#four-startup-refusal-cases) for
full error text):

| Case | Error |
|------|-------|
| (i) `model_config.yaml` missing | `model_config.yaml is missing: expected at <path>` |
| (ii) File unparsable | `model_config.yaml at <path> is unparsable: <reason>` |
| (iii) Backend cannot serve the model | `embedding model "<name>" is not servable: ...` |
| (iv) Dimension mismatch | `embedding model "<name>" produces dimension N but the embeddings table requires dimension 1024: ...` |

Case (iv) is a documented limitation: changing to a model that produces a
different embedding dimension requires rebuilding the `vec0` embeddings table,
which is not supported in v1. Pick a replacement model with dimension 1024, or
plan a full table rebuild before attempting the upgrade.

---

## Part 2: Availability Semantics

### Two-axis binary model

`recall status` reports two independent path states, each binary:

- `operational` — the path is fully functional.
- `not_operational` — one or more required dependencies are unavailable.

When the query path is `not_operational`, every query mode (semantic, lexical,
hybrid, browse) fails with the same reason. There is no partial-degradation
state in which some modes serve while others fail. This simplification ensures
status and behavior are always consistent.

### Status is always responsive

`recall status` (CLI) and `recall_status` (MCP) always answer,
including throughout an upgrade and including when both paths are
`not_operational`. A down path is data reported by status, not an error in
status.

This holds when a dependency probe itself faults. A probe that panics is
reported down with that dependency's usual reason string (a panicking upgrade
probe reads as no upgrade in progress), and the panic is written with a stack
to stderr — `recall serve`'s, or the one-shot command's — as
`recall availability: recovered panic in <probe> probe: <value>`, where
`<probe>` is `database`, `embedder`, `chunker`, `tail`, `upgrade`,
`connector health`, or `supervisor`. The `supervisor` probe reads the
[supervisor block](../reference/surfaces.md#supervisor-block); when it panics
or does not finish within the probe timeout, the block reads
`"heartbeat": "unreadable"` and the paths are unaffected. A down
reason whose dependency is actually healthy is worth checking stderr for. The
ingest availability gate runs the same probes, except `supervisor` and
`connector health`, before every ingest write, so a
probe panic there does not stop ingest: it proceeds, as it does after a probe
read error or timeout.

### Poster reads keep answering

`recall poster list|get|lookup` and `recall_poster_list|get|lookup` answer
whenever the database is readable. Embedder, chunker, tail, connector and
upgrade state do not affect them (a name lookup never calls the embedder),
and the query-path state `recall status` reports does not apply to them: they
keep answering throughout an upgrade and while the query path is
`not_operational`. Under a config problem (`connectors.yaml` invalid, or
missing while the database holds instance data; `visibility.yaml` invalid;
or the pair breaking the cross-file rule), `recall serve` does not start, so
only the CLI commands answer until the problem is fixed. See
[Poster availability and logging](../reference/surfaces.md#poster-availability-and-logging).

### All query modes fail together

When the query path is down, every retrieval mode returns the same refusal
reason. An agent or caller cannot selectively keep lexical retrieval serving
while semantic is broken.

### Failure matrix (SR-8)

| Failure condition | Query path | Ingest path | Notes |
|-------------------|-----------|-------------|-------|
| Embedding backend (TEI) down | `not_operational` — reason: `embedding backend unavailable` | `not_operational` — reason: `embedding backend unavailable` | Affects both paths: query needs TEI for semantic/hybrid; ingest needs TEI to embed new items. |
| Chunking backend (llama-server) down | `operational` | `not_operational` — reason: `chunking backend unavailable` | Query is unaffected. "not_operational" means the ingest pipeline is not draining — events are being durably queued, not dropped. The queue drains once the chunker recovers. |
| Slack tail down (disconnected or gap repair running) | `operational` | `not_operational` — reason: `ingest tail unavailable` | Query is unaffected. On tail reconnect, gap repair runs before live events are dispatched; the ingest path returns to `operational` once both the tail is connected and gap repair has completed. Does not apply when at least one connector instance is configured (enabled or not) and the legacy Slack tail is [not configured](#when-the-legacy-slack-tail-is-configured). |
| Upgrade in progress | `not_operational` — reason: `upgrade in progress: re-embedded X of Y` | `not_operational` — reason: `upgrade in progress: re-embedded X of Y` | Progress is included in the reason string when `total > 0`. The `upgrade` field in the status JSON carries `{in_progress, done, total}`. |
| SQLite unavailable | `not_operational` — reason: `database unavailable` | `not_operational` — reason: `database unavailable` | The status endpoint itself still answers even when the database is unreachable. |

### Chunker-down: pipeline not draining, not events dropped

When the chunking backend is unavailable, the ingest path is reported as
`not_operational`. This means the chunk-and-embed pipeline is not processing
the pending-work queue — not that new events are being lost. The Slack tail
continues to accept new messages and enqueue them durably. Once the chunker
recovers, the queue drains.

### Reason strings

The exact reason strings emitted are:

| Constant | Value |
|----------|-------|
| Embedder down | `embedding backend unavailable` |
| Chunker down | `chunking backend unavailable` |
| Tail down | `ingest tail unavailable` |
| Database unavailable | `database unavailable` |
| Upgrade in progress (no count yet) | `upgrade in progress` |
| Upgrade in progress (with count) | `upgrade in progress: re-embedded X of Y` |
| Connector instance in auth error | `connector instance "<name>": auth error` |
| Connector instance with no successful cycle within 5 minutes, no health recorded | `connector instance "<name>": no successful cycle within 5 minutes` |
| Connector instance with no successful cycle within 5 minutes, health recorded | `connector instance "<name>": no successful cycle within 5 minutes (state <state>)` |
| Connector health could not be read | `connector health unavailable` |

The `ingest tail unavailable` reason does not apply when at least one connector
instance is configured (enabled or not) and the legacy Slack tail is
[not configured](#when-the-legacy-slack-tail-is-configured).

The four connector reasons apply to the ingest path only, in a connector
deployment. The three per-instance reasons name enabled instances only;
`<state>` is the instance's recorded state (see
[Connector deployment status](../reference/surfaces.md#connector-deployment-status)).
`connector health unavailable` names no instance: the read of every enabled
instance's health failed, timed out or panicked. The ingest path carries one
reason, chosen in this order:

1. The reasons above the connector rows (database, embedder, chunker,
   upgrade, tail) win over every connector reason.
2. Otherwise `connector health unavailable`, when the read failed.
3. Otherwise the first enabled instance, by name, that forces a reason. For
   one instance, `auth error` wins over `no successful cycle within 5 minutes`.

#### When the legacy Slack tail is configured

The legacy Slack tail is configured when `RECALL_SLACK_APP_TOKEN` or
`RECALL_SLACK_BOT_TOKEN` is set to a non-blank value in the environment of the
process reporting status: `recall serve` for `recall_status`, the `recall
status` process itself for the CLI. It is the same check `recall serve` uses to
decide whether to start the tail. A one-shot `recall status` run from a shell
that exports either token therefore applies the tail signal, and, having no
live tail, reports `ingest tail unavailable`, even when supervised serve runs
without the tokens.

These strings are identical across both surfaces (CLI, MCP). The
query-refusal gate uses the same constants as the status surface, so
`recall query` exits with the same reason string that `recall status` shows.

### JSON shape

```json
{
  "query": {
    "state": "not_operational",
    "reason": "upgrade in progress: re-embedded 42 of 1000"
  },
  "ingest": {
    "state": "not_operational",
    "reason": "upgrade in progress: re-embedded 42 of 1000"
  },
  "upgrade": {
    "in_progress": true,
    "done": 42,
    "total": 1000
  }
}
```

`reason` is omitted from the JSON when the path is `operational` (JSON
`omitempty`). `upgrade` is omitted when no upgrade is in progress.
`supervisor` is present only when a supervisor has written its state to the
queried state directory; its fields are in the
[surface reference](../reference/surfaces.md#supervisor-block). `mode`,
`mode_warnings`, `config_problem`, `admin_secret` and `connectors` are
present only in a connector deployment or under a config problem; see
[Connector deployment status](../reference/surfaces.md#connector-deployment-status).

`state` serializes as exactly `"operational"` or `"not_operational"`.
