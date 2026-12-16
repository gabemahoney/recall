# Operator Setup Guide

This guide takes a new operator from nothing to a running `recall serve` that
ingests the instances in [`connectors.yaml`](connectors.md), Slack included
([The Slack connector](#3-the-slack-connector)), serves the CLI and MCP
surfaces. With semantic search on, use
[release validation](serve.md#release-validation); with it off, use the
[Lexical-Only CLI/MCP health checks](lexical-only.md#start-and-check-health).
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
| [Slack connector settings](slack-connector.md) | DMs with bots, threads, the rescan, rate limits and the request budget |
| [`topics.yaml`](topics-config.md) | Topic caps, the embedder rules for Topics, disk footprint |
| [Starting `recall serve`](serve.md) | Flags, startup order, fault containment, test seams, release validation |
| [Query log](query-log.md) | `RECALL_QUERY_LOG` and the invocation log |
| [Upgrade runbook](upgrade-and-availability.md) and [Availability semantics](availability.md) | Changing the embedding model; reading path states and failures |

## Operator-only steps

Agents never perform these steps; every other step in these docs an agent
can do.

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
  ([Writing the file](secrets.md#writing-the-file)) and a Slack instance's
  user token ([Step 1](#step-1-create-the-app-from-the-connector-manifest),
  [Step 2](#step-2-install-the-app-and-store-the-token)), including
  [replacing or removing one](secrets.md#rotating-or-removing-the-admin-secret).
  Agents never create, read, copy or edit the file, and never create the app
  or handle the token. An agent checks only the file's mode and owner
  (`ls -l` on its path), that `recall status` reports
  `admin secret: present`, and that the Slack instance's state is not
  `auth`.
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
the symptom below.

| Symptom | Remedy |
|---------|--------|
| Instance `auth`; ingest `not_operational` (`connector instance "work": auth error`) | Check the token and secrets file as in [Rate limited and `auth`](slack-connector.md#rate-limited-and-auth). |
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

A `kind: slack` instance reads the channels on its allowlist from one Slack
workspace and, unless turned off, the token owner's 1:1 DMs with qualifying
bots ([DMs with bots](slack-connector.md#dms-with-bots)). It polls the Slack
Web API with a user token of a recall-owned internal Slack app, and it only
reads: it writes nothing back to Slack. Its other settings are in
[Slack connector settings](slack-connector.md).

**The connector needs exactly one Slack credential: its app's user token
(`xoxp-`).** It needs no bot token (`xoxb-`) and no app-level token
(`xapp-`); do not create either, and set no Slack environment variable. The
connector app holds only the read scopes the connector needs, and its token
lives in recall's [secrets file](secrets.md), never in an environment
variable.

### Step 1: create the app from the connector manifest

**Operator-only** ([operator-only steps](#operator-only-steps)). The app is
defined by `slack-connector-app-manifest.yml` in the repo root. It declares
exactly these user scopes, all read-only: `channels:history`,
`groups:history`, `channels:read`, `groups:read`, `users:read`,
`im:history` and `im:read`.

It has no bot user and no bot scope, no event subscriptions, no Socket
Mode, no distribution (it stays in the one workspace it is installed in) and
no app-level token. A test pins the scope list, so the file in the repo is
the app to create. The manifest's header comment says what each scope is
for.

Go to [api.slack.com/apps](https://api.slack.com/apps), click **Create New
App**, choose **From an app manifest**, pick the workspace, paste the
contents of `slack-connector-app-manifest.yml`, and create the app. Do not
add an app-level token or any scope, and do not turn on token rotation: a
rotating app issues `xoxe.xoxp-` tokens, which fail the connector's `xoxp-`
check (`auth`), and Slack does not let you turn rotation off again. The
manifest sets `token_rotation_enabled: false`.

### Step 2: install the app and store the token

**Operator-only** ([operator-only steps](#operator-only-steps)). In the
app's settings, install it to the workspace as the user whose access the
connector should have. Its **User OAuth Token** (under
**OAuth & Permissions**) begins `xoxp-`. The connector sees exactly what
that user can see.

Write the token into the secrets file under a key you choose, here
`slack_work_token`: an ASCII letter or `_` followed by letters, digits and
`_`, and not `admin_secret`. Run these in bash, as the user that runs
recall, and paste the token at the prompt:

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
mkdir -p "$(dirname "$f")"
( umask 077 && : >> "$f" )
chmod 600 "$f"
read -rs -p 'Slack user token: ' tok && printf 'slack_work_token=%s\n' "$tok" >> "$f"; unset tok; echo
```

The token never appears on screen, on a command line or in shell history.
Run the last line once per key: a repeated key makes the file `rejected`.
Never print the file; `ls -l "$f"` shows `-rw-------` and your user
([Secrets file and admin](secrets.md)).

To replace the token, write a new file with every other line kept, then
move it into place:

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
rm -f "$f.new"
read -rs -p 'Slack user token: ' tok && ( umask 077
  { grep -v -E '^[[:space:]]*slack_work_token[[:space:]]*=' "$f" || true
    printf 'slack_work_token=%s\n' "$tok"
  } > "$f.new" ) && mv "$f.new" "$f"; unset tok; echo
recall supervise restart serve
```

A token that still works is replaced only when serve restarts; one Slack
has refused is replaced at the next retry, within 5 minutes
([When a change takes effect](secrets.md#when-a-change-takes-effect)).

### Step 3: declare the instance

Declaring the first instance makes the state directory a connector
deployment for good, so put [`visibility.yaml`](visibility.md) and the
admin secret in place first
([A connector deployment is permanent](connectors.md#a-connector-deployment-is-permanent)).

Add a `kind: slack` instance to `connectors.yaml` with the channels to read
and the token's key ([Instances](connectors.md#instances)):

```yaml
instances:
  - name: work
    kind: slack
    channels:
      - C0EXAMPLE01
    token_key: slack_work_token
```

A channel's ID is at the bottom of its details in Slack. The token's owner
is learnt from Slack, and with no DM key the instance also reads the owner's
[DMs with bots](slack-connector.md#dms-with-bots). Restart serve
([The restart rule](connectors.md#the-restart-rule)):

```
recall supervise restart serve
```

Serve logs
`recall serve: connector instance "work" (slack) started: cycle interval 2m0s`,
and `recall status --state-dir <serve.state_dir>` shows the instance as
`backfilling` until every channel's history is read, then `ok`. A channel
the token's owner cannot read shows as `conversation_unavailable` while the
other channels are read. Then [onboard each bot](visibility.md#bot-onboarding).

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
