# Upgrade runbook

How to change the embedding model, and how to roll a change back. How to
read `recall status` and what each failure condition means is in
[Availability semantics](availability.md).

## What a model upgrade does

Switching the embedding model requires re-embedding every item and chunk in
the database under the new model. With
[semantic search on](setup.md#2-model_configyaml), including when the key
is absent, `recall` handles this automatically on startup: it compares the
configured model against the recorded active model in the database and
enters upgrade mode when they differ.

An off-to-on start with a different configured model follows this same
upgrade; use the [turn-on procedure](lexical-only.md#turn-semantic-search-on-or-off)
for provisioning and restart steps. Until message re-embedding completes,
all message-query modes (browse, lexical, semantic and hybrid) and ingest
are refused ([During the upgrade window](#during-the-upgrade-window)).
Messages stored while off are included and become semantically searchable
afterwards when the embedder is up.

See [Topics during a model upgrade](#topics-during-a-model-upgrade) for
Topic behavior, subject to the
[Catch-Up cancelled-upgrade limit](../architecture/semantic-search.md#ending-and-shutdown).
The startup routes and crash safety are in the
[model upgrade architecture](../architecture/model-upgrade.md).

## Turning semantic search off during an unfinished upgrade

An off start with an unfinished model upgrade exits non-zero with exactly:

```text
recall serve: semantic search is off, but a model upgrade is unfinished: turn semantic search on to finish or cancel it (see the upgrade runbook), then turn it off
```

The refusal happens before any database writes, including migrations,
deployment-latch writes and queue changes. Turn
[semantic search on](setup.md#2-model_configyaml), then
[resume and finish the upgrade](#resume-after-interrupt) or
[cancel it by returning to the old model](#during-the-upgrade-return-to-the-old-model).
Once it is finished or cancelled, turn semantic search off and restart serve.

## Preconditions

Before starting an upgrade:

- Semantic search is on, as configured in [setup](setup.md#2-model_configyaml).
- The supervisor and all three children are running (see the
  [health check](setup.md#health-check)).
- The new model is in the embedder's hub cache. Put it there the way
  [provisioning step 1](provisioning.md#step-1-embedding-model) does, with
  the new hub ID and that step's disk pre-flight. The new model must produce
  1024-dimensional vectors (see case (iv) under
  [Configuration refusal cases](#configuration-refusal-cases)).
- Complete the [PID-namespace check](../release.md#2-validate-that-exact-commit),
  then run `make release-validate`. Record the result. You will re-run it
  after the upgrade to confirm correctness.

The supervisor launches the embedder; never stop or start a sidecar by hand.

## Step 1 — Edit `model_config.yaml`

In the state directory, update `embedding_model` to the new model's hub ID:

```yaml
embedding_model: <new hub ID>
```

The value must equal the `embedder.model_id` you set in Step 2, which the
embedder reports from its `/info` endpoint (see
[Model identity](provisioning-gpu.md#model-identity)). The comparison is
byte-for-byte.

## Step 2 — Point the supervisor at the new model

In `supervisor.yaml` (see the
[supervisor config file](supervisor-config.md)), set `embedder.model_id` to
the same hub ID. Change `embedder.model` too if the new model sits in a
different hub cache root.

## Step 3 — Restart the supervisor

The supervisor reads `supervisor.yaml` only when it starts, and
`recall supervise restart embedder` does not re-read it. Stop the supervisor
and start it again (see
[Start, stop and restart](supervisor-operations.md#start-stop-and-restart)):

```
recall supervise stop
~/.local/bin/recall-supervise-start
```

Serve detects the mismatch itself (no flag or command), logs to `serve.log`
([Logs](supervisor-operations.md#logs)):

```
recall serve: startup routing: upgrade required (old="<old>", new="<new>"); will run upgrade engine concurrently with host
```

and answers status at once while the upgrade runs in the background.

Then run the
[post-provisioning check](health-checks.md#post-provisioning-check): the
embedder must report the new hub ID.

## During the upgrade window

While the upgrade is running:

- **Both paths are `not_operational`.** Message queries and annotate are
  refused on both surfaces, standalone CLI processes included (the gate is
  durable database state), with `upgrade in progress: re-embedded X of Y`.
- **Status** always answers and shows `upgrade: re-embedded X of Y`. In a
  connector deployment the counts are
  [admin-only](availability.md#upgrade-counts-are-admin-only): watch as
  admin ([Admin through the CLI](secrets.md#admin-through-the-cli)).
- **Topic calls, poster reads, membership reads and fetch** keep answering
  ([Topics during a model upgrade](#topics-during-a-model-upgrade),
  [poster and membership reads](availability.md#poster-and-membership-reads-keep-answering),
  [fetch](../reference/fetch.md#availability-and-logging)).
- **Connector instances** keep cycling but store no messages and move no
  cursor; membership snapshots and poster refresh still run, so membership
  never goes stale from the upgrade alone
  ([ingester architecture §2](../architecture/ingester.md#2-the-upgrade-window)).
- **Chunking and embedding of earlier messages wait** and resume under the
  new model once the upgrade completes.
- **Topic clean-up pauses**
  ([Topic writes and space](topics-config.md#topic-writes-and-space)) until
  the upgrade completes; Topic results and usage are unaffected.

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

The check then re-embeds edited messages from their new text. When the
check itself skipped some, it logs:

```
recall serve: upgrade engine: coverage check skipped entries edited or deleted while they were re-embedded (count=N)
```

No action is needed.

Expected downtime is proportional to corpus size and backend throughput. It
includes that check, which walks the IDs of the whole corpus once more and
re-embeds only what is missing.

## Completion

When the upgrade completes:

- `recall serve` logs:
  ```
  recall serve: upgrade complete
  ```
- Both paths return to their state without an upgrade
  ([Failure matrix](availability.md#failure-matrix)).
- Connector instances resume at their next cycle from their stored cursors
  (a page cut short is fetched again, harmlessly), and waiting chunking and
  embedding resume under the new model, with no restart.
- Old-model message vectors are deleted from the database. If that deletion
  fails, the upgrade still completes and serve keeps running on the new
  model. It logs this line before the `upgrade complete` line:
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

## Topics during a model upgrade

All Topic calls keep answering throughout the message upgrade, on CLI and
MCP, including standalone `recall topic` commands while serve runs the
upgrade. They carry no upgrade reason and follow their own
[availability checks](availability.md#topic-availability). Alias changes and
merges keep working through both the message upgrade and the Topic re-embed
phase.

From the upgrade's start, semantic and hybrid Topic search use the new model
on both surfaces. A value without a recorded vector of that model is counted
in `not_yet_searchable` and has no semantic rank; hybrid can still return
its lexical match. Lexical search and every other Topic call remain
available. The
[Topic status block](../reference/status-callers.md#topic-block) reports
Topic figures separately: the `upgrade` line and JSON block, its done and
total counts, and the upgrade reason count messages and their chunks only.
Message upgrade completion does not wait for Topic work.

New values, and values still pending when the upgrade begins, are embedded
with the incoming model during the message upgrade. They share the embedder
with message re-embedding through the
[fair interleaving](topics-config.md#how-topics-share-the-embedder).
Existing backlog values wait for the
[Topic re-embed phase](#during-the-topic-re-embed-phase), which begins when
the message upgrade completes.

Re-embedding after key changes waits until the message upgrade completes, so
it never lengthens the message-search outage. A value without an
incoming-model vector is embedded once in the phase, using its keys then. A
value that already has an incoming-model vector keeps it meanwhile and is
re-embedded after the message upgrade completes.

Failed Topic values appear in admin status's `failed`, never `pending`, and
retry with growing backoff from 1 minute up to 30 minutes. A failed value
with a current-model vector stays searchable on it; without one it counts in
its owner's `not_yet_searchable`.

### During the Topic re-embed phase

Message search is back while existing Topic values are re-embedded with the
new model in the background, below message work and ordinary Topic work.
Every Topic call keeps working on CLI and MCP, including standalone CLI
calls, under the
[Topic availability checks](availability.md#topic-availability). Semantic
and hybrid searches use only the new model; values without its recorded
vector remain in `not_yet_searchable`. Hybrid can still return their lexical
matches. Values added during the upgrade or the phase are embedded as usual;
the [freshness targets](topics-config.md#how-topics-share-the-embedder)
apply to new values. Key-change re-embedding runs at ordinary Topic-work
rank during the phase, including for backlog values that already have a
new-model vector. Their place in `awaiting re-embedding` and phase progress
follows the [phase counting rule](../reference/status-callers.md#topic-block).

Watch the phase with `recall status` as admin
([Admin through the CLI](secrets.md#admin-through-the-cli)). The line
`topic re-embed phase: re-embedded <n>, awaiting <n>` appears while the
phase runs and disappears when it ends. Failed values are counted under the
`topics:` line's `failed`, never as awaiting. Bots never see phase progress.
During the message upgrade itself, progress is the message `upgrade:` line
only. The same admin progress is available through MCP; field definitions
are in
[Caller-scoped status](../reference/status-callers.md#caller-scoped-status).

The phase ends automatically after the live backlog values have new-model
vectors or are failed and the required failed-value attempts below are
complete. Every nonfailed backlog value then has a new-model vector; new and
pending values continue their ordinary processing. The phase advances and
ends only while serve runs with an embedder resolved at startup. Restarting
such a serve resumes its remaining work. Starting a new model upgrade during
the phase replaces it; existing values are re-embedded with the newest model
after that message upgrade completes.

Once the phase ends, the replaced models' Topic vectors are deleted in the
background without operator action (see
[Topic disk footprint](topics-config.md#topic-disk-footprint)) and are never
used meanwhile, including after an upgrade back to an earlier model.

### Failed Topic values around an upgrade

A value already failed when an upgrade starts is not retried during the
message upgrade. It waits for the Topic phase and retries with the new model
in the backlog. A backlog value that fails during the phase stays there and
retries after its backoff. The phase cannot end until every live value
failed at its start has had one attempt with the new model during the phase,
even if that attempt fails again. Removed values and deleted Topics need no
attempt.

A value still failed when the phase ends retries as ordinary Topic work,
ranked last, after backoff. Values added during the upgrade or phase, and
values pending when the upgrade started, keep their ordinary failed-value
handling. If one is failed when the Topic phase begins, it too must have an
attempt during that phase, as ordinary Topic work.

## Step 4 — Run release validation

If the shell has changed, repeat the
[PID-namespace check](../release.md#2-validate-that-exact-commit) first.

```
make release-validate
```

Every release-tagged test must pass. Inspect the failing test and its error
before diagnosing a model-quality regression.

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

This holds across any number of restarts, with no other action. To abandon
the upgrade instead, see
[Rolling back a model upgrade](#rolling-back-a-model-upgrade).

## Rolling back a model upgrade

How to roll back depends on whether the upgrade has completed: while it
runs, `recall status` shows an `upgrade:` line, and once it completes
`serve.log` shows `recall serve: upgrade complete`. Until it completes, the
old model stays the active model: the database switches to the new model
only in the upgrade's last step, and the old model's vectors are kept until
then. Serve reads `model_config.yaml` only when it starts, so every rollback
below takes effect at a restart. There is no separate cancel command.

### During the upgrade: return to the old model

1. In `model_config.yaml`, set `embedding_model` back to the old model's hub
   ID, the model the database still records as active.
2. In `supervisor.yaml`, set `embedder.model_id` back to the same hub ID,
   and `embedder.model` back too if you changed it in
   [Step 2](#step-2--point-the-supervisor-at-the-new-model). The two files
   must name the same model, as in
   [Step 1](#step-1--edit-model_configyaml).
3. Restart the supervisor:
   ```
   recall supervise stop
   ~/.local/bin/recall-supervise-start
   ```

When serve starts, it finds the unfinished upgrade with the config naming
the active model, and cancels the upgrade instead of resuming it.
`serve.log` shows:

```
recall serve: startup routing: cancelled pending upgrade to "<new>" (re-embedded X of Y; partial vectors deleted) because model_config.yaml now names the active model "<old>"; continuing on the active model
```

The line names the target the upgrade recorded when it started. If the
upgrade was stopped before it saved its first batch of vectors, the line
reads
`cancelled pending upgrade to "<new>" (re-embedded X of Y; no partial vectors)`
instead, followed by the same `because ...` text.

If serve cannot delete the partial vectors, the cancellation still stands
and serve keeps running on the old model. The line then reads
`cancelled pending upgrade to "<new>" (re-embedded X of Y; partial vectors not all deleted)`,
and a second line starting `recall serve: cancel pending upgrade:` gives the
cause. The leftover vectors are never queried, and serve deletes them at its
next start. If serve cannot clear the upgrade state, it exits with an error
containing `recall serve: cancel pending upgrade:`, and its next start tries
the cancellation again.

An upgrade begun by an older recall version records no target, so serve
names it from the partial vectors it deletes. With none, the line reads
`cancelled pending upgrade (target not recorded; re-embedded X of Y; no partial vectors)`,
and when the delete fails it names no target:
`cancelled pending upgrade (re-embedded X of Y; partial vectors not all deleted)`.

The cancellation:

- **Discards the upgrade's work.** The vectors it wrote under the new model
  are deleted. Starting the same upgrade again later begins from zero.
- **Clears the upgrade state.** `recall status` shows no upgrade: no
  `upgrade:` line, no `upgrade` field in the JSON, and neither path carries
  the `upgrade in progress` reason.
- **Keeps the old model's data.** Queries are answered at once, with no
  re-embed, and ingest, chunking and embedding resume as after
  [Completion](#completion), under the old model.

Then run the
[post-provisioning check](health-checks.md#post-provisioning-check): the
embedder must report the old hub ID. Topic search uses the old model again
from that restart; values without a recorded vector of it count as not yet
searchable.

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
and upgrades from the old model to the third one, starting from zero. When
the routing line shows `done=0`, the `cancelled pending upgrade` line is
absent, as there is no progress to reset; any vectors the abandoned upgrade
already wrote are still deleted, with the same `deleted vectors` line.
Everything under [During the upgrade window](#during-the-upgrade-window) and
[Completion](#completion) applies, then
[Step 4](#step-4--run-release-validation). Topic search uses the newly
chosen model from that restart, with the
[same not-yet-searchable rule](#topics-during-a-model-upgrade).

### After the upgrade completed

Once the upgrade has completed, the new model is the active model and the
old model's message vectors are deleted (or, if that deletion failed, left
in place and never queried; see [Completion](#completion)). Rolling back is
then another upgrade, from the new model back to the old one: follow this
runbook from [Preconditions](#preconditions) with the old model's hub ID.
Serve logs `upgrade required (old="<new>", new="<old>")` and re-embeds the
whole corpus under the old model, with the same downtime as the first
upgrade. [Topics during a model upgrade](#topics-during-a-model-upgrade)
applies to every upgrade, including one back to an earlier model.

## Configuration refusal cases

`recall serve` exits non-zero, without touching the database, in the
[four startup-refusal cases](setup.md#four-startup-refusal-cases), which
give each error text and the rule for an unreachable embedder. Case (iv),
a model of another dimension than 1024, is unsupported: it needs a rebuild
of the `vec0` embeddings table, so pick a 1024-dimensional model.
