# Operator Setup Guide

This guide takes a new operator from nothing to a running `recall serve` that
ingests the instances in [`connectors.yaml`](connectors.md), including
[Slack through Reader bots](#3-the-slack-connector), and serves the CLI and
MCP surfaces. With semantic search on, use
[release validation](serve.md#release-validation); with it off, use the
[Lexical-Only CLI/MCP health checks](lexical-only.md#start-and-check-health).
For an existing Slack install, follow the operator-only
[Reader bot cutover](#reader-bot-cutover) before starting the new release.
The operator docs, in the order a new install uses them:

| Doc | What it covers |
|-----|----------------|
| [Install](install.md) | `make install`, supervisor assets, the empty `visibility.yaml`, checkout state, reinstall |
| [Lexical-Only Deployment](lexical-only.md) | Install, supervise and check browse/lexical search without GPU sidecars; turn semantic search on or off |
| [Model Guide](model-guide.md) | Choose models, batch limits and chunker placement by GPU memory and device count; install and prove the configuration |
| [Supervisor config file](supervisor-config.md) | `supervisor.yaml`: keys, sidecar arguments, refusals, child environments |
| [Supervisor operations](supervisor-operations.md) | Start, stop, restart, autostart, state and control directories, ports, adoption, logs |
| [Provisioning](provisioning.md) and [Provisioning on the GPU](provisioning-gpu.md) | Models, the CUDA runtime and chunker, the GPU proofs, device rules |
| [Drain run](drain-run.md) | The backlog drain measurement after provisioning |
| [Health checks](health-checks.md) | Reading the supervisor block, post-provisioning, MCP attach and admin status checks |
| [Sidecars](sidecars.md) | Embedder and chunker roles, tier selection, worker log lines |
| [`connectors.yaml`](connectors.md) | Instances, cycle settings, the restart rule, the JSONL format |
| [Secrets file and admin](secrets.md) | The secrets file, its states, admin through the CLI and MCP |
| [`visibility.yaml` and bot onboarding](visibility.md) | What each caller sees, and each bot's MCP entry |
| [Slack connector settings](slack-connector.md) | Reader polling, threads, the rescan, rate limits and the request budget |
| [`topics.yaml`](topics-config.md) | Topic caps, the embedder rules for Topics, disk footprint |
| [Starting `recall serve`](serve.md) | Flags, startup order, fault containment, test seams, release validation |
| [Query log](query-log.md) | `RECALL_QUERY_LOG` and the invocation log |
| [Upgrade runbook](upgrade-and-availability.md) and [Availability semantics](availability.md) | Changing the embedding model; reading path states and failures |

## Operator-only steps

Agents never perform these steps; every other step in these docs an agent
can do.

- **[Reader bot cutover](#reader-bot-cutover)**, once per existing Slack
  install, including its stopped-state backup and verification.
- **Pod resume.** The desktop session's
  [autostart](supervisor-operations.md#autostart-at-login) brings everything
  back at graphical login. On headless systemd hosts, enable lingering for
  [boot autostart without login](supervisor-operations.md#autostart-after-reboot-without-login);
  install enables the user unit but never changes lingering. With semantic
  search on, run the
  [post-provisioning check](health-checks.md#post-provisioning-check) and
  the GPU proofs as in
  [After a pod resume](provisioning-gpu.md#after-a-pod-resume). With it off,
  use the [Lexical-Only health checks](lexical-only.md#start-and-check-health).
- **[Rebuilding the GPU embedding binary](provisioning-gpu.md#rebuilding-the-gpu-embedding-binary)**,
  only when provisioning fails on both CUDA runtimes.
- **Writing the secrets file** and every secret in it: the admin secret
  ([Writing the file](secrets.md#writing-the-file)) and each Reader's bot
  token ([Step 1](#step-1-prepare-each-readers-app),
  [Step 2](#step-2-install-the-app-and-store-the-token)), including
  [replacing or removing one](secrets.md#rotating-or-removing-the-admin-secret).
  Agents never create, read, copy or edit the file, change a Reader's app,
  reinstall it or handle its token. An agent checks only the file's mode
  and owner (`ls -l` on its path), that `recall status` reports
  `admin secret: present`.
- **Checks that need the admin secret or the live secrets file**: the
  [Slack budget measurement](slack-connector.md#the-budget-measurement), the
  [secrets-exposure check](secrets.md#secrets-exposure-check) and the
  [admin status check](health-checks.md#admin-status-check). Record what
  they show in the rollout notes, never in the repo.
- **Approving each per-bot MCP entry** and its poster ID before it is
  written, and **restarting the bot** afterwards
  ([Bot onboarding](visibility.md#bot-onboarding)). The agent backs up and
  writes the entry, reads back its scope, and verifies from a neutral
  directory, never from a session in the bot's working directory.

## Install

Prerequisites: local Go 1.26.x, git, make and GNU coreutils. From a checkout
whose HEAD is local `main`'s commit, or the commit of an annotated `vX.Y.Z`
or `vX.Y.Z-rc.N` tag ([Checkout state](install.md#checkout-state)), run:

```
make install
```

Install builds `recall` and installs it as `~/.local/bin/recall`, which must
be on `PATH`, together with the supervisor assets and, when it is safe to,
an empty `visibility.yaml`. The details, the install directory override and
every refusal are in [Install](install.md). For no-login startup on systemd,
follow [boot autostart](supervisor-operations.md#autostart-after-reboot-without-login):
the operator enables lingering with `loginctl enable-linger`, after configuring
the supervisor. Reload an existing manager with `systemctl --user daemon-reload`.

## Install troubleshooting

If `git config --get-regexp 'url\..*\.insteadof'` shows GitHub HTTPS
rewritten to SSH and `cargo build` fails to fetch a Git dependency, rerun it
with `CARGO_NET_GIT_FETCH_WITH_CLI=true` exported: Cargo then fetches with
your `git` and the authentication it already uses.

Use `recall status` and the [logs](supervisor-operations.md#logs) to match
the symptom below. For per-Reader details, the operator runs the
[admin status check](health-checks.md#admin-status-check).

| Symptom | Remedy |
|---------|--------|
| A Reader reports `auth`, or all Readers fail | Follow the checks in [Reader states](availability.md#reader-states). |
| After declaring the Slack instance and restarting serve, ingest is still `not_operational` with `no ingest source configured` | Check `connectors.yaml` in the [state directory](#1-state-directory): it is missing or lists no instance. [Declare the instance](#step-3-declare-the-instance), or fix the file named by a `config problem:` line, then run `recall supervise restart serve`. |
| `admin secret: rejected`; stderr says `secrets file "<path>" not loaded: group or other permission bits are set` | Follow [Secrets file states](secrets.md#secrets-file-states), then [restart serve](secrets.md#when-a-change-takes-effect). |
| Chunking stalls; `chunker.log` has `exceeds the available context size` | Check the [context cap](supervisor-config.md#chunker-arguments) (`--ctx-size 16384` or more) and follow [Chunk and summary worker log lines](sidecars.md#chunk-and-summary-worker-log-lines) to apply the fix. |
| `caller identity missing` | Pass `--principal <instance>:<ID>`. For a bot, check its [entry](visibility.md#step-2-the-entry) with `claude mcp get recall` in its directory, then [restart the bot](visibility.md#step-4-restart-the-bot). |
| A bot gets `caller not recognized` | Its ID is not a known bot of a configured instance. Take the ID from [the bot poster list](visibility.md#step-1-find-the-bots-poster-id). |
| A bot's recall tool returns `recall serve unavailable, retrying` | Follow [Bots across serve restarts and reboots](supervisor-operations.md#bots-across-serve-restarts-and-reboots). |
| A bot's recall tool fails with `missing required resultType` | Its `recall mcp-stdio` bridge predates v0.1.1, and its Claude Code (2.1.291 or later) speaks MCP revision 2026-07-28. [Reinstall](install.md#reinstall), then restart the bot. |
| `visibility config missing` | [Restore or create `visibility.yaml`](visibility.md#invalid-or-deleted-file), then restart serve. |
| Embedder log has `Using CPU instead`, `DriverError` or `CUDA_ERROR` | Follow [GPU attempt and proof](provisioning.md#step-2-gpu-attempt-and-proof): check the [embedder arguments](supervisor-config.md#embedder-arguments), CUDA runtime and MIG device. Use its shared-mode batch limit on a 24 GB device. |
| A child shows `port_conflict` | [Find the port holder](supervisor-operations.md#port-conflicts). |
| chunker `not_started`, `nvidia-smi -L lists no GPU or MIG device besides the embedder's` | Follow the [supervisor-block remedy](health-checks.md#reading-the-supervisor-block) for `dedicated` mode, then [stop and start the supervisor](supervisor-operations.md#start-stop-and-restart). |
| No child starts | Find the `supervisor config "<path>" refused: <problem>` line in [loop.log](supervisor-operations.md#logs) and fix the key named by the [refusal](supervisor-config.md#refusal). |

## 1. State directory

`recall` keeps all persistent state in a single directory on the host.
Resolution order (first non-empty wins):

1. `--state-dir <path>` flag passed to every `recall` subcommand. Given
   empty or whitespace-only, the flag is refused, not skipped (see the
   [global flags](../reference/surfaces.md#cli-recall))
2. `RECALL_STATE_DIR` environment variable
3. Default: `$XDG_DATA_HOME/recall` when `XDG_DATA_HOME` is set, otherwise
   `$HOME/.local/share/recall`

With write access, the directory is created automatically if it does not
exist. `recall status` also creates an empty `recall.db` when absent.

One-shot CLI reads (`query`, including `--cursor`, `status`, `poster
list|get|lookup|conversations`, and `conversation members`) automatically
fall back to read-only access when the directory or database is not writable.
This requires an existing `recall.db` with the current schema and readable
`recall.db-wal` and `recall.db-shm` files, normally kept open by `recall serve`.
A connector deployment must already have its enforcement latch set by a
writable run.
The fallback creates and migrates nothing; missing state, WAL companions,
or initialization must be resolved with write access first. See the
[logging contract](query-log.md) for unwritable log rows. Topic reads take an
owner lease and require write access, as do Topic writes, `fetch`, `annotate`,
`serve` and install commands.

The directory's root holds the database (`recall.db`),
[`model_config.yaml`](#2-model_configyaml), the optional
[`topics.yaml`](topics-config.md) and, when connector instances are
configured, [`connectors.yaml`](connectors.md) and
[`visibility.yaml`](visibility.md). Under the supervisor it is
[`serve.state_dir`](supervisor-operations.md#supervised-state-directory).

### Backup rule

Stop `recall serve` before copying the state directory. A raw file copy of a
running WAL database is not a supported backup path. The database file is
`recall.db` inside the state directory; both that file and the WAL files
(`recall.db-wal`, `recall.db-shm`) must be captured in the same copy
operation while the process is stopped.

Topics cannot be rebuilt from any source, so a backup of the state directory
is their only protection. Back up only by copying the stopped state
directory, SQLite's backup API or `VACUUM INTO`; never by an SQL dump and
restore. An SQL dump and restore can renumber the internal rows by which the
vector index locates its data. Once clean-up has deleted chunks and left
gaps, that breaks the restored Topic vectors. A message re-ingest, a
connector cycle and a model upgrade preserve stored Topic keys and values.

## 2. `model_config.yaml`

`recall serve` reads `model_config.yaml` from the root of the state
directory once at startup and holds its settings until restart. The file
must exist and be valid before the store opens for writes. `recall` never
writes this file.

```yaml
embedding_model: Qwen/Qwen3-Embedding-0.6B
```

The optional `semantic_search` key accepts exactly `on` or `off`; absent
means `on`. With it on, `embedding_model` is required: the model's hub ID,
matching `embedder.model_id` in `supervisor.yaml`
([Model identity](provisioning-gpu.md#model-identity)). Changing the model
while on is a [model upgrade](upgrade-and-availability.md).

The minimal off configuration is:

```yaml
semantic_search: off
```

While off, `embedding_model` is optional and unused. In either mode, a
present value must be non-empty after trimming whitespace. With the switch
off, serve uses neither the embedder nor the chunker and ignores `RECALL_EMBEDDER`,
`RECALL_TEI_ENDPOINT` and `RECALL_LLM_ENDPOINT`. No flag, environment
variable or GPU detection turns semantic search off.

### Four startup-refusal cases

`recall serve` prints one of the following to stderr and exits non-zero when
the config is invalid. In no case does the process enter upgrade mode or
write to the database.

| Case | Trigger | Error text (verbatim) |
|------|---------|----------------------|
| (i) Missing file | `model_config.yaml` absent from the state directory | `model_config.yaml is missing: expected at <absolute-path>` |
| (ii) Unparsable | Invalid YAML or switch; missing `embedding_model` while on, or an invalid/empty model value when present | `model_config.yaml at <path> is unparsable: <reason>` |
| (iii) Unservable | The embedder responds with a different model than configured | `embedding model "<name>" is not servable: backend is serving "<other-name>"` |
| (iii) Unservable | The embedder responds with an error | `embedding model "<name>" is not servable: backend responded: <error>` |
| (iv) Dimension mismatch | Probed dimension differs from the required 1024 | `embedding model "<name>" produces dimension <N> but the embeddings table requires dimension 1024: a dimension-changing model requires rebuilding the vec0 embeddings table, which is currently unsupported — pick a model with dimension 1024 or plan a full rebuild` |

An invalid switch is case (ii), with exactly
`model_config.yaml at <path> is unparsable: semantic_search must be on or off`.

Model probes and cases (iii) and (iv) apply only with semantic search on or
the key absent; off never probes. While on, an unreachable or unresolved
embedder gives no verdict: serve accepts a valid file and can start degraded,
except that an upgrade or resume stops startup without a resolved embedder.
If resolution and config validation both fail on that path,
`resolve embedder for model_config probe: <error>` is printed. The routes are
in [Startup routing](../architecture/model-upgrade.md#2-startup-routing);
what a degraded on start serves is in
[Availability semantics](availability.md#query-modes-while-the-query-path-is-down).
For the separate off-start refusal during an unfinished upgrade, see the
[upgrade runbook](upgrade-and-availability.md#turning-semantic-search-off-during-an-unfinished-upgrade).

## 3. The Slack connector

A `kind: slack` instance polls every conversation its Reader bots belong
to in one workspace: public and private channels, 1:1 DMs with people or
bots, and group DMs. There is no conversation list. recall only reads;
it writes nothing back to Slack and never changes a Reader's app.

Each Reader's bot token lives in the [secrets file](secrets.md), never in
an environment variable. For configuration and workspace topology, see
[Instances](connectors.md#instances); for failures and recovery, see
[Reader states](availability.md#reader-states). Before adding Readers,
understand [what a declared bot sees](visibility.md#what-a-declared-bot-sees),
including the admin's access to stored messages.

For a fresh install, follow steps 1–3 below. To move an existing Slack
install to Readers, use [Reader bot cutover](#reader-bot-cutover) instead.

### Step 1: prepare each Reader's app

**Operator-only** ([operator-only steps](#operator-only-steps)). Open each
Reader bot's own app at [api.slack.com/apps](https://api.slack.com/apps).
Under **OAuth & Permissions**, add the following read-only scopes to
**Bot Token Scopes** and reinstall the app to its workspace (a workspace
admin may need to approve it). Preserve the app's existing capabilities.
Do not enable token rotation.

<a id="reader-app-scopes"></a>

#### Reader scopes

- `channels:history`
- `groups:history`
- `im:history`
- `mpim:history`
- `channels:read`
- `groups:read`
- `im:read`
- `mpim:read`
- `users:read`

### Step 2: install the app and store the token

**Operator-only** ([operator-only steps](#operator-only-steps)). In the
Reader bot's own app, copy the **Bot User OAuth Token** from
**OAuth & Permissions** after reinstalling it. It begins `xoxb-`. Never
copy a token from a bot host's files.

Write the token into the secrets file under a key you choose, here
`slack_reader_one`: an ASCII letter or `_` followed by letters, digits and
`_`, and not `admin_secret`. Run these in bash, as the user that runs
recall, and paste the token at the prompt:

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
mkdir -p "$(dirname "$f")"
( umask 077 && : >> "$f" )
chmod 600 "$f"
read -rs -p 'Reader bot token: ' tok && printf 'slack_reader_one=%s\n' "$tok" >> "$f"; unset tok; echo
```

The token never appears on screen, on a command line or in shell history.
Run the last line once per Reader, choosing a different key for each:
a repeated key makes the file `rejected`.
Never print the file; `ls -l "$f"` shows `-rw-------` and your user
([Secrets file and admin](secrets.md)).

To replace the token, write a new file with every other line kept, then
move it into place:

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
rm -f "$f.new"
read -rs -p 'Reader bot token: ' tok && ( umask 077
  { grep -v -E '^[[:space:]]*slack_reader_one[[:space:]]*=' "$f" || true
    printf 'slack_reader_one=%s\n' "$tok"
  } > "$f.new" ) && mv "$f.new" "$f"; unset tok; echo
```

Repeat with each Reader's key as needed. Token replacement follows
[When a change takes effect](secrets.md#when-a-change-takes-effect);
to use a new token immediately, run `recall supervise restart serve`.

### Step 3: declare the instance

Declaring the first instance makes the state directory a connector
deployment for good, so put [`visibility.yaml`](visibility.md) and the
admin secret in place first
([A connector deployment is permanent](connectors.md#a-connector-deployment-is-permanent)).

Add a `kind: slack` instance to `connectors.yaml` with its Reader Keys
([Instances](connectors.md#instances)). Each entry names a secrets-file
key, never a token:

```yaml
instances:
  - name: work
    kind: slack
    readers:
      - slack_reader_one
```

Restart serve ([The restart rule](connectors.md#the-restart-rule)):

```
recall supervise restart serve
```

Serve logs
`recall serve: connector instance "work" (slack) started: cycle interval 2m0s`,
and `recall status --state-dir <serve.state_dir>` shows the instance as
`backfilling` until the readable discovered conversations are caught up, then
`ok` ([unavailable conversations](availability.md#connector-health-and-backfilling)
do not hold it in `backfilling`).
The operator then runs the
[admin status check](health-checks.md#admin-status-check), compares each
Reader's state with
[Reader states](availability.md#reader-states), then
[onboards each bot](visibility.md#bot-onboarding).

### Reader bot cutover

**Operator-only** ([operator-only steps](#operator-only-steps)). Run this
once on each install that runs a Slack instance, covering all its existing
Slack instances and any new workspace instance in one pass.

Plan an outage: new serve refuses the old configuration, and old serve
refuses the Reader configuration. Queries fail if serve runs between steps
5 and 6. Stopping first confines the outage to this controlled interval and
startup recovery.

1. **Prepare every Reader app.** Add the [Reader app scopes](#reader-app-scopes)
   to each bot's own app and reinstall it in its intended workspace, as in
   [Step 1](#step-1-prepare-each-readers-app).
2. **Store each Reader token on this install.** Use the
   [no-echo token procedure](#step-2-install-the-app-and-store-the-token),
   choosing a distinct secrets-file key for each Reader. Keep the old
   owner-token key until step 9.
3. **Stop serve and keep it stopped.** Follow
   [Start, stop and restart](supervisor-operations.md#start-stop-and-restart).
   For a supervised install, stop the loop, supervisor and children; a child
   restart does not provide the stopped interval needed for backup and
   configuration edits. Prevent autostart at a new login from relaunching
   it during this interval. Keep other state-directory writers stopped too.
4. **Back up this install's state directory.** Follow the
   [backup rule](#backup-rule) while serve is stopped. Keep this pre-cutover
   copy for restoration under the previous release.
5. **Install the release.** Follow [Reinstall](install.md#reinstall) through
   installation, leaving its start step until step 7 here.
6. **Change `connectors.yaml` to Readers.** Follow
   [Instances](connectors.md#instances), replacing the removed Slack keys
   with `readers`. Retain each existing instance's name, such as `work`;
   use a separate instance, such as `home`, for another workspace. The
   linked example uses `slack_work_reader_a` and `slack_work_reader_b` for
   `work`, and `slack_home_reader` for `home`; these are keys, never tokens.
   Check the complete decided Reader list for every instance, including
   Readers needed to keep stored channels and DMs. Read the
   [removal-before-completion warning](#cutover-data-and-purge) before
   dropping any Reader. **Before starting, confirm each Reader app is
   installed in that instance's intended workspace.**
7. **Start serve.** Follow the existing
   [start procedure](supervisor-operations.md#start-stop-and-restart).
   Allow for the startup and first-cycle delays below.
8. **Verify every Slack instance as admin.** Run the
   [admin status check](health-checks.md#admin-status-check) against this
   install's state directory. For every Slack instance, require every configured
   Reader in `credentials` to be `ok` or `rate_limited`, `tenant_id` to
   match the intended workspace, and `cutover_purge.state` to be `done`.
   Use [Reader states and remedies](availability.md#reader-states) and
   [Cutover data and purge](#cutover-data-and-purge) if these checks fail;
   field definitions and audiences are in
   [Connector deployment status](../reference/status.md#connector-deployment-status).
   A pending or refused purge is not completion: do not proceed to step 9.
9. **Retire this install's old owner-token key.** Only after step 8 passes
   for every Slack instance, remove that key using the
   [safe key-removal procedure](secrets.md#rotating-or-removing-the-admin-secret),
   substituting the old owner-token key for the example key. Preserve every
   other entry, including `admin_secret` and all Reader keys; never print
   the secrets file.

After step 7, the first eligible cycle performs the purge before refreshing
membership. Until that cycle finishes, ingest becomes `not_operational`
once the last pre-stop successful cycle is five minutes old. Conversations
whose stored membership exceeds
[`membership_max_age`](visibility.md#membership_max_age-and-the-cross-file-rule)
are admin-only. A successful cycle refreshes membership and clears these
cutover delays. Recovery is paced: the first request waits a minute after
client creation, and [rate limits](slack-connector.md#rate-limits), paging
and purge work can extend startup.

**The first workspace binding is permanent.** Readers installed in another
workspace can bind that workspace on first authentication and still look
healthy; they need not report `tenant_mismatch`. The purge-everything
refusal below protects existing data but does not undo that binding. If
`tenant_id` is wrong, switching to correct-workspace Readers cannot repair
the recorded workspace, and there is no editable Tenant setting.

To undo the cutover for this or any other reason, stop the new serve using
step 3, restore the step-4 state-directory backup, install the previous
release while still stopped, then follow the linked start procedure.
Never run the previous release against the migrated database.

#### Cutover data and purge

Stored conversations a Reader lists carry on with the same conversation
reference, items, item IDs and external IDs, cursors, backfill state and
fetched count, thread marks and poster IDs. Cutover adds no history reads
beyond the existing rescan and thread rereads and the remaining unfinished
backfill. The former owner's DM with a configured Reader continues.
**A stored channel survives only if a Reader belongs to it at cutover.**

The one-time purge deletes pre-cutover stored conversations no Reader
lists, including previously deselected channels and the owner's DMs with
non-Reader bots. Their items, chunks, vectors, annotations and
cursor, thread, membership and conversation state go with them. Poster
records, logs, Topics and other conversations stay. New conversations
backfill normally; an empty new instance completes an empty purge and then
backfills its Readers' conversations. Deleting this data does not shrink
the database file.

While `cutover_purge.state` is `pending`:

- **Without a `note`:** a configured non-duplicate Reader may be Failing
  (inspect its admin state and follow [Reader states](availability.md#reader-states)),
  or its Reader Listing has not completed in the same listing call this
  cycle. Listing completeness is not shown in status: even all Readers
  `ok` or `rate_limited` can need a later cycle's complete listing.
  Failed or partial listings never establish non-membership.
- **With a `note`:** the proposed purge would delete every pre-cutover
  stored conversation. Check the Readers' workspace. There is no override.
  If the recorded workspace is correct, correcting Readers or their
  membership can let a later eligible listing complete the purge. If the
  recorded workspace is wrong, restore the backup as above.

The [status reference](../reference/status.md#connector-deployment-status)
defines the purge fields and who can see them. Pending or refused purges
allow ordinary ingest to continue; they do not prove the cutover complete.

**Removing a Reader from `readers` before the purge is `done` permanently
deletes stored conversations only it can see**, such as the former owner's
DM with that bot, when the remaining Readers allow the purge to complete.
Keep the full intended Reader list until completion. After `done`, ordinary
Reader removal or leaving a conversation stops further reads but keeps
history; it becomes admin-only when membership goes stale, as described in
[Reader membership](slack-connector.md#reader-membership).

## 4. Embedding sidecar (embedder)

This section applies with semantic search on. With it off, use the
[Lexical-Only health checks](lexical-only.md#start-and-check-health).
Choose the embedder build and batch limit with the [Model Guide](model-guide.md).

**Model:** `Qwen/Qwen3-Embedding-0.6B` (1024-dimensional vectors)  
**Server:** the GPU build of TEI (`text-embeddings-router`)  
**Port:** `embedder.port`, default `8080`, on `127.0.0.1`

The supervisor launches the embedder from the `embedder` keys of its
[config file](supervisor-config.md#keys) and keeps it running, on the GPU
device the [device rule](provisioning-gpu.md#device-rule) picks at each
launch (a MIG device, or a whole GPU when the host lists none), with no CPU
fallback. When it cannot start, status shows why
([Reading the supervisor block](health-checks.md#reading-the-supervisor-block)),
the supervisor retries under the restart backoff, and serve runs degraded.
It loads its model offline from `embedder.model`, the hub cache
[Provisioning](provisioning.md) fills. Its endpoints and tiers are in
[Sidecars](sidecars.md#the-embedder).

## 5. Chunking sidecar (chunker)

This section applies with semantic search on. With it off, use the
[Lexical-Only health checks](lexical-only.md#start-and-check-health).
Choose chunker placement with the [Model Guide](model-guide.md#suggestions).

**Model:** `Qwen2.5-7B-Instruct` quantized GGUF, Q5_K_M class, in two split
parts  
**Server:** llama-server, on the CPU or a GPU, as `chunker.device_mode` says  
**Port:** `chunker.port`, default `8081`, on `127.0.0.1`

The supervisor launches the chunker from the `chunker` keys of its
[config file](supervisor-config.md#keys) and keeps it running.
`chunker.device_mode` says where it runs. The supervisor owns the device: it
adds `--n-gpu-layers` after `chunker.args` and sets the chunker's
`CUDA_VISIBLE_DEVICES` (see
[Child environments](supervisor-config.md#child-environments)):

| `chunker.device_mode` | Where the chunker runs | llama-server build |
|---|---|---|
| `cpu` (default) | On the CPU, with `--n-gpu-layers 0` and an empty `CUDA_VISIBLE_DEVICES`, which hides every CUDA device even from a CUDA build. The supervisor runs no `nvidia-smi` for it | The CPU build, or a CUDA build whose CUDA libraries resolve |
| `dedicated` | On a GPU or MIG device of its own that does not overlap the embedder's: `chunker.device` when set, else picked at each launch (see [Device rule](provisioning-gpu.md#device-rule)). `--n-gpu-layers 999` | A CUDA build ([step 5](provisioning-gpu.md#step-5-cuda-chunker-only-for-a-gpu-mode)) |
| `shared` | On the embedder's device, both resident at once. `--n-gpu-layers 999` | A CUDA build ([step 5](provisioning-gpu.md#step-5-cuda-chunker-only-for-a-gpu-mode)) |

The supported chunker builds are llama.cpp's CPU build and a CUDA build.
`CUDA_VISIBLE_DEVICES` hides CUDA devices only: a build on another GPU
backend, such as Vulkan or SYCL, ignores it, so `cpu` mode cannot keep such
a build off its GPU.

Use `dedicated` on a host with a second GPU or MIG device, and `shared` on
a host with one GPU whose memory holds both sidecars at their peaks: the
chunker with the caps below holds about 6 GB, and the embedder's peak
depends on its `--max-batch-tokens` (see
[Embedder arguments](supervisor-config.md#embedder-arguments)). On a 24 GB
device, `shared` mode takes `"--max-batch-tokens", "4096"` in
`embedder.args`, with its other two arguments unchanged; this is below the
[Topic query deployment rule](topics-config.md#topic-query-deployment-rule)
for values and queries:

```yaml
embedder:
  args: ["--dtype", "float32", "--max-batch-tokens", "4096", "--max-batch-requests", "1"]
```

Both sidecars then peak at about 14 GB under full load and hold about 9 GB
at rest. The [8192 embedder peak](supervisor-config.md#embedder-arguments)
leaves too little memory for the chunker on a 24 GB device. 6144 truncates
fewer chunks and should fit (an estimated 19 GB, unmeasured together). On a
device too small for both, use `cpu`. On a 24 GB MIG device chunking runs
about 30 times faster than on the CPU.

A GPU mode never falls back to the CPU, nor in `dedicated` mode to the
embedder's device. When no device can be used, the chunker is `not_started`
with the reason in status, the supervisor retries under the restart backoff,
serve starts degraded once `readiness_bound` expires, and ingest reports
`chunking backend unavailable` until the chunker runs. At each launch
attempt that reaches device placement, `supervisor.log` gets
`chunker: device_mode <mode>`, and in a GPU mode, once a device is chosen,
`chunker: device <uuid> (GPU <i>[, MIG device <j>])`. An attempt held back
by a [port conflict](supervisor-operations.md#port-conflicts) ends before
device placement and logs neither.

The `--ctx-size`, `--parallel` and `--threads` caps are explained under
[Chunker arguments](supervisor-config.md#chunker-arguments):

```yaml
chunker:
  # device_mode: cpu
  args: ["--ctx-size", "16384", "--parallel", "1", "--threads", "8"]
```

Confirm the start after the chunker reaches `running`. `chunker.log` is
appended to across launches, so record its line count before the chunker is
launched or restarted:

```
chunker_log_mark=$(wc -l 2>/dev/null < <log_dir>/chunker.log || echo 0)
```

Then, with `<pid>` the chunker's PID (the `pid=` in
`ss -ltnp 'sport = :<chunker.port>'`, or the new PID that
`recall supervise restart chunker` prints), these three checks must pass in
every mode:

1. Status shows the mode: the chunker's `DETAIL` is `cpu` in `cpu` mode,
   and `device <uuid> (GPU <i>[, MIG device <j>])` in a GPU mode.
2. The process runs with the supervisor's device settings. The first
   command prints `CUDA_VISIBLE_DEVICES=` with nothing after it in `cpu`
   mode, and the device UUID from status in a GPU mode. The second prints
   the command line, which ends `--n-gpu-layers 0` in `cpu` mode and
   `--n-gpu-layers 999` in a GPU mode:

   ```
   tr '\0' '\n' < /proc/<pid>/environ | grep '^CUDA_VISIBLE_DEVICES='
   xargs -0 < /proc/<pid>/cmdline
   ```

3. `GET /props` reports the configured caps: `n_ctx` 16384 and
   `total_slots` 1:

   ```
   curl -fsS http://127.0.0.1:<chunker.port>/props \
     | python3 -c 'import json,sys; p=json.load(sys.stdin); print(p["default_generation_settings"]["n_ctx"], p["total_slots"])'
   ```

In `cpu` mode two more checks must pass:

4. The chunker's memory is well under the host's memory limit: its `VmRSS`
   (`grep VmRSS /proc/<pid>/status`) is roughly the model's size plus a GB
   or two (about 7 GB with the caps above), not tens of GB.
5. Nothing of the GPU is in use. With the CPU build, no CUDA, GPU or offload
   line is in the log since the mark, and no CUDA library is mapped into the
   process. Exclude the model-path line, whose path may contain those words.
   Both commands print nothing (if the log rotated, so it now holds fewer
   lines than the mark, read the whole file instead):

   ```
   tail -n +"$((chunker_log_mark + 1))" <log_dir>/chunker.log \
     | grep -v -F "load_model: loading model '" \
     | grep -i -E 'cuda|gpu|offload'
   grep -i cuda /proc/<pid>/maps
   ```

   A CUDA build loads its CUDA libraries in `cpu` mode too, so neither
   command applies to it. For a CUDA build, check 2's empty
   `CUDA_VISIBLE_DEVICES` is the proof, and the "Processes" table of plain
   `nvidia-smi` has no row for this chunker's `<pid>`.

In a GPU mode, run the
[chunker GPU proof](provisioning-gpu.md#chunker-gpu-proof) instead of checks
4 and 5. A failed check means `chunker.device_mode` or `chunker.args` is
wrong or not applied: fix it, then run `recall supervise stop` and the start
command (the supervisor reads its config only at start).

`chunker.model` is the first of the two parts, which are never merged;
llama-server loads the other itself. `GET /health` answers 503 while the
model loads. What the chunker does for ingest and its worker log lines are in
[Sidecars](sidecars.md#the-chunker).

## Health check

After a start, check the supervisor and serve through the supervised state
directory (`serve.state_dir`, or the default
[state directory](#1-state-directory)):

```
~/.local/bin/recall-supervise-start
recall status --state-dir <serve.state_dir>
```

With semantic search off, use the
[Lexical-Only CLI/MCP health checks](lexical-only.md#start-and-check-health).

With semantic search on, a healthy start shows a heartbeat no older than
`heartbeat_staleness` and every child `running`. With no exits recorded,
it reads:

```
supervisor: running, last heartbeat <time>
CHILD     STATE    RESTARTS_LAST_HOUR  LAST_EXIT  DETAIL
chunker   running  0                   -          cpu
embedder  running  0                   -          device MIG-<uuid> (GPU 0, MIG device 0)
serve     running  0                   -          -
```

`RESTARTS_LAST_HOUR` and `LAST_EXIT` are kept across supervisor restarts,
so after earlier runs a healthy start shows the restarts of the last hour
and each child's last recorded exit instead of `0` and `-`. Every other
state, and the checks to run after provisioning, attaching MCP and a
backfill, are in [Health checks](health-checks.md).
