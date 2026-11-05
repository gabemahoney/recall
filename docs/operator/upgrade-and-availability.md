# Upgrade Runbook and Availability Semantics

This document covers two tightly coupled topics:

1. **Upgrade runbook** — how to change the embedding model, and how to roll
   a change back.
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

During the upgrade window, both the message query path and the ingest path are
`not_operational`. Message queries and ingest calls are refused with the reason
`upgrade in progress: re-embedded X of Y`, or the bare
`upgrade in progress` for callers the counts are withheld from (see
[Upgrade counts are admin-only](#upgrade-counts-are-admin-only)), and
connector instances store no messages. Progress is visible via
`recall status` (CLI) or `recall_status` (MCP).

How serve chooses its startup route and how the upgrade stays safe across a
crash at any step are in the
[model upgrade architecture](../architecture/model-upgrade.md).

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
- **Message queries** on both surfaces (CLI, MCP) are refused with the
  reason: `upgrade in progress: re-embedded X of Y`
- **Topic calls** keep answering on both surfaces, including a standalone CLI
  process, as described in [Topics during a model upgrade](#topics-during-a-model-upgrade).
- **Ingest calls** (annotate) on both surfaces are refused with the same
  reason string.
- **Status** always answers regardless of path state. Monitor via the CLI:
  ```
  recall status [--state-dir <path>]
  ```
  or the equivalent `recall_status` MCP tool against a running `recall serve`.
  Progress is shown as `upgrade: re-embedded X of Y`.
- **In a connector deployment the counts are admin-only.** Every other
  caller sees `upgrade: in progress` and the bare reason
  `upgrade in progress`, in status and in its query refusals
  ([Upgrade counts are admin-only](#upgrade-counts-are-admin-only)). Run the
  status command as admin
  ([Admin through the CLI](setup.md#admin-through-the-cli)) to watch the
  progress.
- **Connector instances** keep cycling but store no messages: polling and
  backfill fetch nothing, and no cursor moves. Membership snapshots and
  poster refresh are not gated and run in every cycle, so a long upgrade
  never by itself makes a conversation's membership stale or a poster's
  name out of date. A refused message is not a failure and not an error
  class. Details are in
  [ingester architecture §2](../architecture/ingester.md#2-the-upgrade-window).
- **Chunking and embedding wait.** Messages stored before the window whose
  chunks or vectors were not yet written are not processed while the
  upgrade runs. They are processed once it completes, under the new model,
  with no restart.
- **Poster and membership reads** keep answering
  ([Poster and membership reads keep answering](#poster-and-membership-reads-keep-answering)).
- **Topic clean-up pauses.** All background Topic clean-up batches (see
  [How Topic writes are bounded](setup.md#how-topic-writes-are-bounded)) pause
  for the whole upgrade, a resumed one included, and continue once
  the upgrade completes. Topic results and usage are unaffected.
- **Standalone CLI** — a `recall query` or `recall annotate` launched in
  a separate terminal while `recall serve` is running the upgrade in another
  process will also refuse with the upgrade reason. The upgrade gate is
  enforced against durable database state, not against the live process.

Just before switching to the new model, serve checks that every item and
chunk stored before the upgrade began has a vector under it and re-embeds
any that does not, such as a message whose edit was applied during the
window. Only when it re-embedded some does it log, to `serve.log`:

```
recall serve: upgrade engine: coverage check re-embedded entries that had no vector under "<new>" (count=N)
```

A message edited or deleted while it was being re-embedded is skipped rather
than given a vector of its old text, or of a message that no longer exists.
When the re-embed skipped some, serve logs at the end of the re-embed:

```
recall serve: upgrade engine: re-embed skipped entries edited or deleted while they were re-embedded (count=N)
```

The check then re-embeds edited messages from their new text. When the check
itself skipped some, it logs:

```
recall serve: upgrade engine: coverage check skipped entries edited or deleted while they were re-embedded (count=N)
```

No action is needed.

Expected downtime is proportional to corpus size and backend throughput. It
includes that check, which walks the IDs of the whole corpus once more and
re-embeds only what is missing.

### Completion

When the upgrade completes:

- `recall serve` logs:
  ```
  recall serve: upgrade complete
  ```
- Both paths return to their state without an upgrade: `operational` when
  healthy, except that with no connector instance configured (as in open
  mode) the ingest path reads `not_operational` with
  `no ingest source configured` ([Failure matrix](#failure-matrix)).
- Connector instances resume message ingest at their next cycle, from their
  stored cursors. A page cut short by the window is fetched again;
  re-delivery is idempotent, so that is harmless.
- Chunking and embedding that waited through the window resume under the
  new model. No restart is needed.
- Old-model message vectors are deleted from the database. If that deletion
  fails, the upgrade still completes and serve keeps running on the new model. It
  logs this line before the `upgrade complete` line:
  ```
  recall serve: upgrade engine: delete superseded-model vectors (model="<old>"): <error>; the upgrade is complete and the leftover vectors are never queried; the next start on model "<new>" deletes them
  ```
  No action is needed: the next start of `recall serve` on the new model
  deletes the leftover vectors. A
  [rollback to the old model](#after-the-upgrade-completed) re-embeds over
  them instead, and an upgrade to a third model deletes them when it starts.
- After this point, no query can be satisfied by an old-model vector.
- Existing Topic values are re-embedded afterwards in the
  [Topic re-embed phase](#during-the-topic-re-embed-phase).

### Topics during a model upgrade

All Topic calls keep answering throughout the message upgrade, on CLI and
MCP, including standalone `recall topic` commands while serve runs the
upgrade. They carry no upgrade reason and follow their own
[availability checks](#topic-availability). Alias changes and merges keep
working through both the message upgrade and the Topic re-embed phase.

From the upgrade's start, semantic and hybrid Topic search use the new model
on both surfaces. A value without a recorded vector of that model is counted
in `not_yet_searchable` and has no semantic rank; hybrid can still return its
lexical match. Lexical search and every other Topic call remain available.
The [Topic status block](../reference/status-callers.md#topic-block) reports Topic
figures separately: the `upgrade` line and JSON block, its done and total
counts, and the upgrade reason count messages and their chunks only. Message
upgrade completion does not wait for Topic work.

New values, and values still pending when the upgrade begins, are embedded
with the incoming model during the message upgrade. They share the embedder
with message re-embedding through the
[fair interleaving](setup.md#how-topics-share-the-embedder). Existing backlog
values wait for the [Topic re-embed phase](#during-the-topic-re-embed-phase),
which begins when the message upgrade completes.

Re-embedding after key changes waits until the message upgrade completes, so
it never lengthens the message-search outage. A value without an incoming-model
vector is embedded once in the phase, using its keys then. A value that already
has an incoming-model vector keeps it meanwhile and is re-embedded after the
message upgrade completes.

Failed Topic values appear in admin status's `failed`, never `pending`, and
retry with growing backoff from 1 minute up to 30 minutes. A failed value
with a current-model vector stays searchable on it; without one it counts in
its owner's `not_yet_searchable`.

#### During the Topic re-embed phase

Message search is back while existing Topic values are re-embedded with the
new model in the background, below message work and ordinary Topic work.
Every Topic call keeps working on CLI and MCP, including standalone CLI
calls, under the [Topic availability checks](#topic-availability). Semantic
and hybrid searches use only the new model; values without its recorded
vector remain in `not_yet_searchable`. Hybrid can still return their lexical
matches. Values added during the upgrade or the phase are embedded as usual;
the [freshness targets](setup.md#how-topics-share-the-embedder) apply to new
values. Key-change re-embedding runs at ordinary Topic-work rank during the
phase, including for backlog values that already have a new-model vector.
Their place in `awaiting re-embedding` and phase progress follows the
[phase counting rule](../reference/status-callers.md#topic-block).

Watch the phase with `recall status` as admin
([Admin through the CLI](setup.md#admin-through-the-cli)). The line
`topic re-embed phase: re-embedded <n>, awaiting <n>` appears while the
phase runs and disappears when it ends. Failed values are counted under
the `topics:` line's `failed`, never as awaiting. Bots never see phase
progress. During the message upgrade itself, progress is the message
`upgrade:` line only. The same admin progress is available through MCP;
field definitions are in [Caller-scoped status](../reference/status-callers.md#caller-scoped-status).

The phase ends automatically after the live backlog values have new-model
vectors or are failed and the required failed-value attempts below are
complete. Every nonfailed backlog value then has a new-model vector; new and
pending values continue their ordinary processing. The
phase advances and ends only while serve runs with an embedder resolved at
startup. Restarting such a serve resumes its remaining work. Starting a new
model upgrade during the phase replaces it; existing values are re-embedded
with the newest model after that message upgrade completes.

Once the phase ends, the replaced models' Topic vectors are deleted in the
background without operator action (see [Topic vector storage](setup.md#topic-vector-storage))
and are never used meanwhile, including after an upgrade back to an earlier model.

#### Failed Topic values around an upgrade

A value already failed when an upgrade starts is not retried during the
message upgrade. It waits for the Topic phase and retries with the new model
in the backlog. A backlog value that fails during the phase stays there and
retries after its backoff. The phase cannot end until every live value failed
at its start has had one attempt with the new model during the phase, even if
that attempt fails again. Removed values and deleted Topics need no attempt.

A value still failed when the phase ends retries as ordinary Topic work,
ranked last, after backoff. Values added during the upgrade or phase, and
values pending when the upgrade started, keep their ordinary failed-value
handling. If one is failed when the Topic phase begins, it too must have an
attempt during that phase, as ordinary Topic work.

### Step 4 — Run release validation

```
make release-validate
```

All release-tagged acceptance tests must pass before the deployment is
considered valid. A failing test means the new model's vectors do not satisfy
the corpus-level quality requirements.

---

## Resume after interrupt

If `recall serve` is stopped mid-upgrade and started again with
`model_config.yaml` still naming the new model:

- The durable upgrade-state row persists in the database.
- On the next `recall serve` startup, the routing decision is:
  ```
  recall serve: startup routing: resume interrupted upgrade (in-progress, done=N, total=M, ...)
  ```
  and, when `N` is above 0, the upgrade engine then logs:
  ```
  recall serve: upgrade engine: resuming (done=D/T, old="<old>", new="<new>")
  ```
- The upgrade resumes from the first item or chunk not yet re-embedded, not
  from zero, even if messages were deleted in the meantime.
- The routing line shows the progress saved before the restart. The engine's
  line counts only the re-embedded items and chunks that still exist, so `D`
  can be lower than `N` when messages were deleted in the meantime.
  `recall status` shows the engine's count from then on.
- The message paths stay `not_operational` until the upgrade completes;
  [Topic calls keep answering](#topics-during-a-model-upgrade).

This holds across any number of restarts. The operator does not need to take
any additional action; just restart `recall serve`. To abandon the upgrade
instead, see [Rolling back a model upgrade](#rolling-back-a-model-upgrade).

---

## Rolling back a model upgrade

How to roll back depends on whether the upgrade has completed: while it runs,
`recall status` shows an `upgrade:` line, and once it completes `serve.log`
shows `recall serve: upgrade complete`. Until it
completes, the old model stays the active model: the database switches to the
new model only in the upgrade's last step, and the old model's vectors are
kept until then. Serve reads `model_config.yaml` only when it starts, so every
rollback below takes effect at a restart. There is no separate cancel command.

### During the upgrade: return to the old model

1. In `model_config.yaml`, set `embedding_model` back to the old model's hub
   ID, the model the database still records as active.
2. In `supervisor.yaml`, set `embedder.model_id` back to the same hub ID, and
   `embedder.model` back too if you changed it in
   [Step 2](#step-2--point-the-supervisor-at-the-new-model). The two files
   must name the same model, as in
   [Step 1](#step-1--edit-model_configyaml).
3. Restart the supervisor:
   ```
   recall supervise stop
   ~/.local/bin/recall-supervise-start
   ```

When serve starts, it finds the unfinished upgrade with the config naming the
active model, and cancels the upgrade instead of resuming it. `serve.log`
shows:

```
recall serve: startup routing: cancelled pending upgrade to "<new>" (re-embedded X of Y; partial vectors deleted) because model_config.yaml now names the active model "<old>"; continuing on the active model
```

The line names the target the upgrade recorded when it started. If the upgrade
was stopped before it saved its first batch of vectors, the line reads
`cancelled pending upgrade to "<new>" (re-embedded X of Y; no partial vectors)`
instead, followed by the same `because ...` text.

If serve cannot delete the partial vectors, the cancellation still stands and
serve keeps running on the old model. The line then reads
`cancelled pending upgrade to "<new>" (re-embedded X of Y; partial vectors not all deleted)`,
and a second line starting `recall serve: cancel pending upgrade:` gives the
cause. The leftover vectors are never queried, and serve deletes them at its
next start. If serve cannot clear the upgrade state, it exits with an error
containing `recall serve: cancel pending upgrade:`, and its next start tries
the cancellation again.

An upgrade begun by an older recall version records no target, so serve names
it from the partial vectors it deletes. With none, the line reads
`cancelled pending upgrade (target not recorded; re-embedded X of Y; no partial vectors)`,
and when the delete fails it names no target:
`cancelled pending upgrade (re-embedded X of Y; partial vectors not all deleted)`.

The cancellation:

- **Discards the upgrade's work.** The vectors it wrote under the new model
  are deleted. Starting the same upgrade again later begins from zero.
- **Clears the upgrade state.** `recall status` shows no upgrade: no
  `upgrade:` line, no `upgrade` field in the JSON, and neither path carries
  the `upgrade in progress` reason.
- **Keeps the old model's data.** Its vectors were never touched, so queries
  are answered at once, with no re-embed. Connector instances resume message
  ingest at their next cycle, from their stored cursors, and chunking and
  embedding that waited through the window resume under the old model.

Then run the [post-provisioning check](setup.md#post-provisioning-check): the
embedder must report the old hub ID.

Topic search uses the old model again from that restart; values without a
recorded vector of it count as not yet searchable.

### During the upgrade: switch to a different model

To move to a third model, neither the active model nor the upgrade's target,
prepare it as under [Preconditions](#preconditions) and follow
[Step 1](#step-1--edit-model_configyaml) to
[Step 3](#step-3--restart-the-supervisor) with its hub ID. Serve resumes the
upgrade toward the third model. The upgrade engine compares the third model
with the target the upgrade recorded when it started, finds that the saved
progress was made toward another model, so it cannot be reused, and cancels
it, whether or not the abandoned upgrade wrote any vectors:

```
recall serve: startup routing: resume interrupted upgrade (in-progress, done=X, total=Y, old="<old>", new="<third>")
recall serve: upgrade engine: cancelled pending upgrade to "<abandoned>" (re-embedded X of Y) because model_config.yaml now names "<third>"; restarting the re-embed from 0
```

The engine deletes any vectors the abandoned upgrade wrote, logging
`recall serve: upgrade engine: deleted vectors of models that are neither active nor the target (models="<abandoned>")`,
and upgrades from the old model to the third one, starting from zero. When the
routing line shows `done=0`, the `cancelled pending upgrade` line is absent,
as there is no progress to reset; any vectors the abandoned upgrade already
wrote are still deleted, with the same `deleted vectors` line. Everything under
[During the upgrade window](#during-the-upgrade-window) and
[Completion](#completion) applies, then
[Step 4](#step-4--run-release-validation).

Topic search uses the newly chosen model from that restart, with the
[same not-yet-searchable rule](#topics-during-a-model-upgrade).

### After the upgrade completed

Once the upgrade has completed, the new model is the active model and the old
model's message vectors are deleted (or, if that deletion failed, left in place
and never queried; see [Completion](#completion)). Rolling back is then another
upgrade, from the new model back to the old one: follow this runbook from
[Preconditions](#preconditions) with the old model's hub ID. Serve logs
`upgrade required (old="<new>", new="<old>")` and re-embeds the whole corpus
under the old model, with the same downtime as the first upgrade.

[Topics during a model upgrade](#topics-during-a-model-upgrade) applies to
every upgrade, including one back to an earlier model.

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
which is currently unsupported. Pick a replacement model with dimension 1024, or
plan a full table rebuild before attempting the upgrade.

An unavailable backend, including an embedder that cannot be resolved, gives
an indeterminate probe rather than a model or dimension verdict. A valid
explicit model config permits a normal, first-run or cancel route to start
degraded; upgrade and resume require a resolved embedder. When resolution and
config validation both fail, the resolver error takes priority. The complete
[startup rule](setup.md#four-startup-refusal-cases) also covers first-run model
initialization and Topic reconciliation.

---

## Part 2: Availability Semantics

### Two-axis binary model

`recall status` reports two independent path states, each binary:

- `operational` — the path's availability checks pass, allowing requests
  through its availability gate.
- `not_operational` — one or more required dependencies are reported unavailable.

The path state is always one of the two. When the query path is
`not_operational`, every mode it refuses fails with the path's reason. In open
mode that is every mode. In a connector
deployment whose embedder alone is down, browse and lexical keep serving
(see [Query modes while the query path is down](#query-modes-while-the-query-path-is-down)).
The query path still reports `not_operational` with the embedder's reason
then; the served modes are listed in status as additional information
(`query_modes_served`, see [JSON shape](#json-shape)), not as a third state.
Status and request admission use the same availability rule. Passing that gate
does not guarantee that an admitted request succeeds.

TEI availability checks read model metadata without submitting an embedding,
so a busy inference queue alone does not mark the embedder down. This applies
to status and message and Topic searches on CLI and MCP, including standalone
CLI calls. A successful metadata request (`GET /info`) establishes the gate's
TEI availability decision; the actual query embedding (`POST /embed`) can still
fail. The [health and inference contract](../architecture/topics.md#query-embedding-and-refusals)
describes the distinction from startup model validation.

### Status is always responsive

`recall status` (CLI) and `recall_status` (MCP) always answer,
including throughout an upgrade and including when both paths are
`not_operational`. A down path is data reported by status, not an error in
status.

This holds when a dependency probe itself faults. A probe that panics is
reported down with that dependency's usual reason string (a panicking upgrade
probe reads as no upgrade in progress). The first panic per named probe per
provider is written with a stack to stderr — `recall serve`'s, or the one-shot
command's — as
`recall availability: recovered panic in <probe> probe: <value>`, where
`<probe>` is `database`, `embedder`, `chunker`, `upgrade`,
`connector health`, or `supervisor`. Later panics produce
`recall availability: <probe> probe still panicking: N additional panics since T`
only when another panic occurs at least one minute after the previous diagnostic.
Each summary counts panics since the previous diagnostic, including the panic
triggering it. Successful calls and quiet periods neither renew the stack allowance
nor discard pending counts; there is no timer or shutdown flush. A new provider,
including a new one-shot invocation, starts a fresh allowance.

The `supervisor` probe reads the
[supervisor block](../reference/surfaces.md#supervisor-block); when it panics
or does not finish within the probe timeout, the block reads
`"heartbeat": "unreadable"` and the paths are unaffected. A down
reason whose dependency is actually healthy is worth checking stderr for. The
ingest availability gate runs the same probes, except `supervisor` and
`connector health`, before every ingest write, so a
probe panic there does not stop ingest: it proceeds, as it does after a probe
read error or timeout.

The [Topic block](../reference/status-callers.md#topic-block) of status is read the
same way: a Topic read that fails, panics or does not finish within the probe
timeout omits the `topics` block, writes no `recovered panic` line, and leaves
the paths and every other element unaffected.

Status answers every caller and never refuses; in a connector deployment
and under a config problem, what it shows depends on the caller. The tiers
and fields are in
[Caller-scoped status](../reference/status-callers.md#caller-scoped-status).

### Connector health and backfilling

In a connector deployment, status shows each enabled instance's health:
its state (`ok`, `backfilling`, or an error class such as `auth` or
`rate_limited`), the end of its last successful cycle, whether it is being
rate limited and, for a Slack instance, its thread horizon and re-read
window, its rescan window and rescan period, and its DM-list warning when
it has one. Health is per instance and
names no conversation, so every caller sees the same, except the per-method
request counts and the bots behind a DM-list warning, which only admin sees.
The fields are in
[Connector deployment status](../reference/status.md#connector-deployment-status).

- **Backfilling is healthy.** An instance reports `backfilling` while any
  of its conversations is still backfilling, unless the instance failed as
  a whole (`auth`, for example), which it reports instead. `backfilling`
  outranks `conversation_unavailable` and `rate_limited`: an unavailable
  conversation shows as the state only once no conversation is backfilling,
  and `"rate_limited": true` shows whatever the state. Backfill alone never makes the
  ingest path `not_operational`: an instance with a recent successful cycle
  is healthy whatever its backfill state.
- **Per-conversation progress is in the rows.** Each conversation a caller
  can see has a row whose `backfill` reads `in_progress` until its backfill
  reaches the present, then `complete`, with its fetched and stored counts
  ([Caller-scoped status](../reference/status-callers.md#caller-scoped-status)).
- **Rate limited is healthy too.** An instance shows `rate_limited` (and
  `"rate_limited": true`, kept under any state that outranks it) as soon as
  its source asks it to slow down, until a cycle meets no limit or panic
  recovery clears the flag. It waits out the source's retry instruction and
  skips nothing. The query path is
  unaffected, and the ingest path stays `operational` unless no cycle
  succeeds within 5 minutes.
- **One unavailable conversation is healthy too.** `conversation_unavailable`
  means a configured conversation could not be read; the instance's other
  conversations are read and its cycles still succeed.
- **A recovered connector panic records `internal`**, if the health write
  succeeds, preserving the last successful cycle. It does not itself make
  the ingest path `not_operational`; the five-minute staleness rule still
  applies. See [fault containment](setup.md#6-starting-recall-serve) for logging
  and retry behavior.
- **`auth` heals itself.** When the source refuses the instance's
  credentials, the instance stops reading its source and retries at most
  once every 5 minutes, reading the secrets file afresh each time, so a
  fixed or rotated token (for a Slack instance, written as in
  [Step 2](setup.md#step-2-install-the-app-and-store-the-token)) is picked
  up at the next retry (within 5 minutes
  plus one `cycle_interval`) with no restart, and
  ingest resumes from where it stopped. Indexed data stays queryable
  throughout. Membership is not refreshed meanwhile, so once it is older
  than `membership_max_age` the instance's conversations become admin-only
  for message reads until recovery
  ([Admin-only](../architecture/read-path-visibility.md#admin-only)).
- **A DM-list warning means `dm_bots_only` is hiding bots.** It appears
  when `dm_bots_only` leaves out bots whose DM with the token owner would
  otherwise be included, with the number of such bots. It does not change
  the instance's state or the ingest path. Every caller sees the count; run status as
  admin to see which bots (their poster IDs). The DM keys and the operator's
  options are under [DMs with bots](setup.md#dms-with-bots). The warning updates
  after each cycle whose DM listing succeeds and clears when no bot is left
  out; a bot not on `dm_bots_add` that leaves every allowlisted channel
  stops counting two cycles later.
- **What does make the ingest path `not_operational`:** an enabled
  instance in `auth` error, or one with no successful cycle within 5
  minutes. The texts are under [Reason strings](#reason-strings).

### Upgrade counts are admin-only

The upgrade's done and total counts reach only admin and open mode. In a
connector deployment and under a config problem, every other caller sees
the bare `upgrade in progress`:

| Where | Admin and open mode | Every other caller |
|-------|---------------------|--------------------|
| Status table | `upgrade: re-embedded X of Y` | `upgrade: in progress` |
| Status JSON `upgrade` | `{"in_progress": true, "done": X, "total": Y}` | `{"in_progress": true}` |
| Path reasons in status | `upgrade in progress: re-embedded X of Y` | `upgrade in progress` |
| Query refusals (every mode, fresh and continued) | `upgrade in progress: re-embedded X of Y` | `upgrade in progress` |

Annotate's ingest refusal carries the counts too: in a connector deployment
only admin may annotate, so no other caller reaches it. Before the upgrade
has counted its work (total 0), everyone sees the bare reason. In a
connector deployment, monitor the upgrade by running `recall status` as
admin
([Admin through the CLI](setup.md#admin-through-the-cli)).

Topic phase progress is admin-only too, including in disabled mode; open
mode has no Topic block. See [During the Topic re-embed phase](#during-the-topic-re-embed-phase).

### Poster and membership reads keep answering

`recall poster list|get|lookup` and `recall_poster_list|get|lookup` answer
whenever the database is readable. Embedder, chunker, connector and
upgrade state do not affect them (a name lookup never calls the embedder),
and the query-path state `recall status` reports does not apply to them: they
keep answering throughout an upgrade and while the query path is
`not_operational`. Under a config problem (`connectors.yaml` invalid, or
missing while the database holds instance data; `visibility.yaml` invalid;
or the pair breaking the cross-file rule), `recall serve` does not start, so
only the CLI commands answer until the problem is fixed. See
[Poster availability and logging](../reference/posters.md#poster-availability-and-logging).

The membership reads (`recall poster conversations`,
`recall conversation members` and their MCP tools) answer on the same terms
throughout an upgrade and while either path is `not_operational`. They
differ in one way: they pass the caller check of a connector deployment, so
a refused caller is refused in any state, and under a config problem every
caller is refused. See
[Membership availability and logging](../reference/membership.md#membership-availability-and-logging).
In a connector deployment whose embedder alone is down, poster and
membership reads answer alongside browse and lexical (see
[Connector deployments: degraded query modes](#connector-deployments-degraded-query-modes)).

### Topic availability

Topic operations have their own availability checks, independent of the
message query and ingest paths. With the embedder down, `add`, `remove`,
`delete`, `alias-add`, `alias-remove`, `merge`, `get`, `list`, `usage`, admin's
`owners` and lexical `search` keep working on CLI and MCP. Semantic and hybrid
searches are refused with exactly `embedding backend unavailable`, bare on
MCP and after `recall: ` on the CLI. There is no probe-timeout suffix and no
lexical substitution, even when hybrid's lexical leg would match.

New values added during an outage wait as pending and are embedded when the
embedder returns, without caller action. Serve must have resolved an embedder
at startup for its background embedding worker to run. Alias changes and merges
also succeed during an outage. Values awaiting re-embedding retain their
existing vectors and catch up automatically when the embedder returns,
without caller action.

This tier-6 refusal applies when the embedder probe is down, an embed call
ends as unavailable, no current Topic model has been recorded, serve resolved
no embedder, or a one-shot CLI search cannot resolve one. A normal or first-run
serve start that resolves an embedder records the active model as the current
Topic model before Topic background work starts. An upgrade or resume start
records the incoming model before the message upgrade engine starts; Topic
semantic and hybrid searches on CLI and MCP use that model during the upgrade.
One-shot calls only read that record. Stored Topic keys and values are
preserved across model switches. A start without a resolved embedder performs
no reconciliation, leaves the record unchanged and still starts clean-up and the expired-lease
sweep; supported startup routes require a valid explicit model config as
described [above](#configuration-refusal-cases).

Every Topic call requires an available database. An existing database that
cannot be opened or read gives `database unavailable` at tier 2, before caller
and argument checks. With the database available, caller and targeting checks
and all tier-5 argument or cursor validation precede tier 6. The terminal
whole-query rejection follows every other check; the exact texts and conditions
are in the [Topic error catalogue](../reference/topic-overview.md#errors).

An upgrade, a down chunker or tail, no ingest source and connector health never
refuse a Topic call. The message query-path state therefore does not determine
Topic availability; the message-specific rules follow below. Recovery from an
embedder outage permits semantic and hybrid queries again without restarting
a serve whose embedder resolved.

### Query modes while the query path is down

Which retrieval modes a `not_operational` query path still serves depends on
the deployment kind and on why the path is down.

#### Open mode: all modes fail together

In open mode (no connector instance configured), every retrieval mode
(browse, lexical, semantic, hybrid) returns
the same refusal reason whenever the query path is down, whatever the reason.
A caller cannot keep lexical retrieval serving while semantic is broken.

#### Connector deployments: degraded query modes

In a [connector deployment](../reference/connector-deployments.md),
enforced or disabled, the query path is degraded rather than fully refused
while all of these hold: the embedder is down, the database is available and
no upgrade is in progress. Then:

- **Browse and lexical are served** on both surfaces (CLI, MCP), fresh and
  continued, chunk legs included. A browse or lexical cursor chain continues,
  including one started before the outage.
- **Semantic and hybrid are refused** with `embedding backend unavailable`
  (or its probe-timeout form, `embedding backend unavailable: timeout after
  <duration>`), with the same bytes and `request_id` placement as any other
  availability refusal
  ([Query-refusal request id](../reference/query-results.md#query-refusal-request-id)).
  A query with text and no mode is a semantic query and is refused. A
  semantic or hybrid continuation is refused like a fresh query, carrying
  its cursor's `request_id`. Hybrid never runs as lexical: an unserved mode
  is refused, never substituted.
- **Everything else keeps working**: poster reads, membership reads,
  annotate, status and ingestion. Connector cycles keep storing messages
  and refreshing membership and posters. Messages stored during the outage
  are reachable through browse and lexical at once; their chunking and
  embedding are queued and catch up after the embedder recovers, with no
  `recall serve` restart. The ingest path stays `not_operational` with the
  embedder reason until then.
- **Caller checks still run first.** A refused caller gets its caller
  refusal, not the availability refusal
  ([Caller refusals](../reference/connector-deployments.md#caller-refusals)).
- **Status lists the served modes** in `query_modes_served`
  ([JSON shape](#json-shape)).

A connector deployment without `visibility.yaml` is still a connector
deployment, so the rule applies to it: admin reads get browse and lexical,
every other read is refused first with `visibility config missing`, and
status shows `query_modes_served` next to its `config_problem` block.

Outside those preconditions nothing changes: a database outage or an upgrade
in progress refuses every mode in every deployment, and under a config
error (an invalid config file, the pair breaking the cross-file rule, or a
missing `connectors.yaml` over instance data) every query is refused by the
caller checks. A chunker outage never
makes the query path `not_operational`, so it never affects queries.

`recall serve` resolves the deployment kind when it starts, so an install that
becomes a connector deployment gets this rule on the MCP surface at the next
serve start; a one-shot `recall query` resolves the kind on each invocation.

### Failure matrix

| Failure condition | Query path | Ingest path | Notes |
|-------------------|-----------|-------------|-------|
| Embedding backend (TEI) down | `not_operational` — reason: `embedding backend unavailable` | `not_operational` — reason: `embedding backend unavailable` | Affects both paths: query needs TEI for semantic/hybrid; ingest needs TEI to embed new items. Open mode refuses every query mode. A connector deployment (database available, no upgrade) serves browse and lexical, refuses semantic and hybrid, and lists `query_modes_served` in status ([Connector deployments: degraded query modes](#connector-deployments-degraded-query-modes)). Topics keep serving every operation except semantic/hybrid search ([Topic availability](#topic-availability)). |
| Chunking backend (llama-server) down | `operational` | `not_operational` — reason: `chunking backend unavailable` | Query is unaffected. "not_operational" means the ingest pipeline is not draining — events are being durably queued, not dropped. The queue drains once the chunker recovers. |
| Chunker or embedder up but refusing a chunk or summary row's requests (e.g. a prompt over the chunker's context) | `operational` | `operational` | Not shown in status; other rows keep draining. Chunk rows work around the refusal and complete; a summary row is marked failed after 3 refusals of its own. A sidecar that refuses every request fails no row: the rows wait until it is fixed. See [Chunk and summary worker log lines](setup.md#chunk-and-summary-worker-log-lines). |
| No connector instance configured (open mode, a config error, or a connector deployment whose `connectors.yaml` lists no instance) | `operational` | `not_operational` — reason: `no ingest source configured` | Query is unaffected. Nothing ingests until an instance is declared in [`connectors.yaml`](setup.md#3a-connectorsyaml-and-the-jsonl-format) (or, under a config error, the file is fixed) and serve restarts. A deployment with at least one instance configured, enabled or not, never reports it. |
| Upgrade in progress | `not_operational` — reason: `upgrade in progress: re-embedded X of Y` | `not_operational` — reason: `upgrade in progress: re-embedded X of Y` | Progress is included in the reason string when `total > 0`, for admin and in open mode only; every other caller in a connector deployment gets the bare `upgrade in progress` ([Upgrade counts are admin-only](#upgrade-counts-are-admin-only)). The `upgrade` field in the status JSON carries `{in_progress, done, total}`, or `{in_progress}` alone for those callers. |
| Connector instance credentials refused (`auth`) | `operational` | `not_operational` — reason: `connector instance "<name>": auth error` | Indexed data stays queryable. The instance retries at most once every 5 minutes, re-reading the secrets file, and resumes on its own once the token is fixed; no restart is needed ([Connector health and backfilling](#connector-health-and-backfilling)). |
| Connector instance rate limited | `operational` | `operational`, unless no successful cycle within 5 minutes | Status shows `rate_limited` while the instance waits out the source's retry instruction ([Connector health and backfilling](#connector-health-and-backfilling)). |
| SQLite unavailable | `not_operational` — reason: `database unavailable` | `not_operational` — reason: `database unavailable` | The status endpoint itself still answers even when the database is unreachable. Every Topic call is refused ([Topic availability](#topic-availability)). |

### Chunker-down: pipeline not draining, not events dropped

When the chunking backend is unavailable, the ingest path is reported as
`not_operational`. This means the chunk-and-embed pipeline is not processing
the pending-work queue — not that new events are being lost. Connector
instances continue to store new messages and enqueue them durably. Once the
chunker recovers, the queue drains.

### Reason strings

The exact reason strings emitted are:

| Constant | Value |
|----------|-------|
| Embedder down | `embedding backend unavailable` |
| Chunker down | `chunking backend unavailable` |
| No connector instance configured | `no ingest source configured` |
| Database unavailable | `database unavailable` |
| Upgrade in progress (no count yet, or counts withheld from the caller) | `upgrade in progress` |
| Upgrade in progress (with count; admin and open mode only) | `upgrade in progress: re-embedded X of Y` |
| Connector instance in auth error | `connector instance "<name>": auth error` |
| Connector instance with no successful cycle within 5 minutes, no health recorded | `connector instance "<name>": no successful cycle within 5 minutes` |
| Connector instance with no successful cycle within 5 minutes, health recorded | `connector instance "<name>": no successful cycle within 5 minutes (state <state>)` |
| Connector health could not be read | `connector health unavailable` |

`no ingest source configured` applies to the ingest path only, when no
connector instance is configured: in open mode, under a config error (whose
instances are unknown), and in a connector deployment whose `connectors.yaml`
lists no instance. Upgrade, database, embedder and chunker reasons each name
the ingest path before it. A deployment with at least one instance
configured, enabled or not, never reports it.

The four connector reasons apply to the ingest path only, in a connector
deployment. The three per-instance reasons name enabled instances only;
`<state>` is the instance's recorded state (see
[Connector deployment status](../reference/status.md#connector-deployment-status)).
`connector health unavailable` names no instance: the read of every enabled
instance's health failed, timed out or panicked. The ingest path carries one
reason, chosen in this order:

1. The reasons above the connector rows (database, embedder, chunker,
   upgrade, no ingest source) win over every connector reason.
2. Otherwise `connector health unavailable`, when the read failed.
3. Otherwise the first enabled instance, by name, that forces a reason. For
   one instance, `auth error` wins over `no successful cycle within 5 minutes`.

These strings are identical across both surfaces (CLI, MCP). The
query-refusal gate uses the same constants as the status surface, so
`recall query` exits with the same reason string that `recall status` shows.

### JSON shape

During an upgrade, as admin or in open mode:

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

Every other caller in a connector deployment, or under a config problem,
gets the bare reason and the `upgrade` block without counts:

```json
{
  "query": {
    "state": "not_operational",
    "reason": "upgrade in progress"
  },
  "ingest": {
    "state": "not_operational",
    "reason": "upgrade in progress"
  },
  "upgrade": {
    "in_progress": true
  }
}
```

In a connector deployment whose embedder alone is down
([degraded query modes](#connector-deployments-degraded-query-modes)), status
adds `query_modes_served` after `ingest`, listing the modes still served:

```json
{
  "query": {
    "state": "not_operational",
    "reason": "embedding backend unavailable"
  },
  "ingest": {
    "state": "not_operational",
    "reason": "embedding backend unavailable"
  },
  "query_modes_served": ["browse", "lexical"]
}
```

The status table shows it as one line right after the path table, before any
upgrade line:

```
PATH    STATE            REASON
query   not_operational  embedding backend unavailable
ingest  not_operational  embedding backend unavailable
query modes served: browse, lexical
```

`query_modes_served` is present only while that rule applies, and every
caller sees it. It is absent when the query path is `operational`, when the
database is down or an upgrade is in progress, under a config error (an
invalid config file, the pair breaking the cross-file rule, or a missing
`connectors.yaml` over instance data), and always in open mode: open-mode status never contains it.

(The connector-deployment fields that follow are left out of these
examples.) `reason` is omitted from the JSON when the path is `operational`
(JSON `omitempty`). `upgrade` is omitted when no upgrade is in progress.
`supervisor` is present only when a supervisor has written its state to the
queried state directory; its fields are in the
[surface reference](../reference/surfaces.md#supervisor-block). `mode`,
`mode_warnings`, `config_problem`, `admin_secret`, `connectors`, `caller`,
`conversations` and `topics` are present only in a connector deployment or
under a config problem; see
[Connector deployment status](../reference/status.md#connector-deployment-status)
and [Caller-scoped status](../reference/status-callers.md#caller-scoped-status).

`state` serializes as exactly `"operational"` or `"not_operational"`.
