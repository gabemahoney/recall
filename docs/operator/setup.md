# Operator Setup Guide

This guide walks a net-new operator through provisioning `recall` from scratch.
After completing every step you will have a running `recall serve` that ingests
the connector instances configured in
[`connectors.yaml`](#3a-connectorsyaml-and-the-jsonl-format), Slack included
through the [Slack connector](#3f-the-slack-connector), serves the CLI and MCP
surfaces, and passes release validation.

A Slack install needs one Slack credential: the Slack connector's user token
(`xoxp-`), stored in the [secrets file](#3c-secrets-file-and-admin). It needs
no bot token (`xoxb-`), no app-level token (`xapp-`) and no Slack environment
variable.

All concrete values — ports, env vars, file names, error strings — are taken
directly from the shipped implementation.

---

## Operator-only steps

Only the operator performs the steps in this section. Agents never perform
them, even when they can perform every step around them. Every other step in
this guide can be done by an agent.

### Pod resume

**Operator-only.** Resume the pod that runs recall. Nothing else is needed to
bring recall back: the desktop session's autostart runs the start command
(see [Autostart at login](#autostart-at-login)), the start command starts the
respawn loop, the loop starts the supervisor, and the supervisor starts the
embedder, the chunker and `recall serve`. Bots get recall back on their own
once serve is up, even when they start first
([Bots across serve restarts and reboots](#bots-across-serve-restarts-and-reboots)).
Then run the
[post-provisioning check](#post-provisioning-check) and the
[GPU proof](#gpu-proof), reading the embedder log as in
[After a pod resume](#after-a-pod-resume), and with the chunker in a GPU
mode the [chunker GPU proof](#chunker-gpu-proof).

### Rebuilding the GPU embedding binary

**Operator-only.** Rebuild `embedder.binary`, the GPU build of the embedding
server, only when the [provisioning](#provisioning) GPU attempt fails on both
the system CUDA runtime and a fetched runtime, with the recommended
`embedder.args` (see [Config file](#config-file)). The rebuild needs a machine
with CUDA 12.8 or later and is never done on the deployment host. Copy the new
binary to the host, point `embedder.binary` at it, restart the supervisor
(`recall supervise stop`, then the start command) and repeat the
[GPU proof](#gpu-proof).

For CUDA 12.8, [issue #1, point 3](https://github.com/gabemahoney/semantic-search/issues/1)
reports that these packages from NVIDIA's apt repository sufficed instead of
the full `cuda-toolkit-12-8` metapackage:

```text
cuda-compiler-12-8
cuda-libraries-dev-12-8
cuda-cccl-12-8
cuda-nvml-dev-12-8
cuda-driver-dev-12-8
```

The reported build used Ubuntu with glibc 2.39, an RTX 4090,
`nvcc` 12.8.93 and TEI v1.9.4 with `CUDA_COMPUTE_CAP=89` and the
`candle-cuda`, `http` and `dynamic-linking` features. This package set has
not been independently validated here or established as a minimum for other
toolkit versions, distributions or GPUs. These are build dependencies; the
[runtime-only download](#step-3-cuda-runtime-only-if-step-2-failed) supplies
runtime libraries, not the compiler and development files needed to build TEI.

### Writing the secrets file

**Operator-only.** Write recall's secrets file and every secret in it, with
mode 0600 and outside every repository:

- the admin secret, generated and written as in
  [Writing the file](#writing-the-file);
- for a Slack connector instance, its user token: create the recall-owned
  internal Slack app from the shipped manifest
  ([Step 1](#step-1-create-the-app-from-the-connector-manifest)), install it
  to obtain the user token, and write the token under the instance's
  `token_key` ([Step 2](#step-2-install-the-app-and-store-the-token)).

This includes replacing or removing a secret
([Rotating or removing the admin secret](#rotating-or-removing-the-admin-secret),
[replacing the token](#step-2-install-the-app-and-store-the-token)).
Agents never create, read, copy or edit the file, and never create the app
or handle the token. An agent checks only the file's mode and owner
(`ls -l` on its path), that `recall status` reports `admin secret: present`,
and that the Slack instance's state is not `auth`, never the content.

### Running the Slack budget measurement

**Operator-only.** Run the [budget measurement](#the-budget-measurement) of
a Slack connector instance's per-method request counts once its backfill
has completed, and record the counts in the rollout notes,
never in the repo. It reads the counts as admin, which needs the admin
secret, which agents never read.

### Running the secrets-exposure check

**Operator-only.** Run the [secrets-exposure check](#secrets-exposure-check)
against the live secrets file and record its per-location counts in the
rollout notes, never in the repo. Agents never run it against
the live file.

### Running the admin status check

**Operator-only.** Run the
[admin status check](#admin-status-check) of fetched versus stored counts
after a connector's backfill, and record what it shows in the rollout notes,
never in the repo. It needs the admin secret, which agents
never read.

### Approving a per-bot MCP entry

**Operator-only.** Approve each pairing of a bot with the poster ID its
recall MCP entry will declare, and each entry before it is written (see
[Bot onboarding](#3e-bot-onboarding)). An agent writes an approved entry
only after backing up the MCP client's config, with config-only commands,
and afterwards reads back the entry's scope and confirms that no entry with
a literal `--principal` sits at a shared or user-wide scope
([step 3](#step-3-write-the-entry-in-a-per-bot-scope)).

### Restarting a bot after its entry is added

**Operator-only.** Restart each bot after its recall MCP entry is added, so
its sessions load the entry. An agent then runs the neutral-directory
verification ([step 5](#step-5-verify-from-a-neutral-directory)), never a
session in the bot's working directory.

---

## Install

Prerequisites: local Go 1.26.x, git, make and GNU coreutils. `make install`
sets `GOTOOLCHAIN=local` and rejects other Go versions before building;
it does not switch or download toolchains. From a checkout whose HEAD is local
`main`'s commit, or the commit of an annotated `vX.Y.Z` release tag (see
[Checkout state](#checkout-state)), run:

```
make install
```

Install builds `recall` from that commit with Go's embedded VCS stamp and
installs it as `~/.local/bin/recall`. The install directory must be on `PATH`.
To install somewhere else, set `RECALL_INSTALL_BIN_DIR` to a directory you
can write to. It must be an absolute path outside the checkout:

```
make install RECALL_INSTALL_BIN_DIR="$HOME/bin"
```

Pass an already-expanded path, as above, where the shell expands `$HOME`.
Install takes the value literally: make syntax such as
`RECALL_INSTALL_BIN_DIR='$(HOME)/bin'` is not expanded, and is refused
because of the `$`.

Install also creates an empty `visibility.yaml` in recall's state directory
when it is safe to (see [Empty `visibility.yaml`](#empty-visibilityyaml)).
The command ends by printing the read-back command for the installed binary
and the restart step (see [Reinstall](#reinstall)).

### Supervisor assets

Alongside the binary, install puts in place everything the
[supervisor](#supervisor) needs:

| File | Installed as |
|------|--------------|
| `recall-supervise-loop`, the respawn loop | `~/.local/bin/recall-supervise-loop` (beside `recall`) |
| `recall-supervise-start`, the start command | `~/.local/bin/recall-supervise-start` (beside `recall`) |
| `recall-supervise.desktop`, recall's autostart entry | `~/.config/autostart/recall-supervise.desktop` |
| `supervisor.yaml`, from the template `deploy/supervisor.yaml` | `~/.config/recall/supervisor.yaml`, only when absent |

- The two scripts and the autostart entry are each written in full to a
  temporary file beside the destination and renamed over it, like the
  binary. A respawn loop that is running keeps running the script it started
  with, so installing while the supervisor runs is safe.
- The autostart entry's `Exec` line names the installed start command by its
  absolute path.
- `supervisor.yaml` is created from the template only when nothing is at
  the config path. An existing file, edited or not, is never overwritten:
  install prints `install: kept the existing <path> (never overwritten)`.
- With `XDG_CONFIG_HOME` set, the autostart entry goes to
  `$XDG_CONFIG_HOME/autostart` and the config to
  `$XDG_CONFIG_HOME/recall/supervisor.yaml`. To put the autostart entry
  elsewhere, set `RECALL_INSTALL_AUTOSTART_DIR` to an absolute path outside
  the checkout.

### Empty `visibility.yaml`

Install also writes one file into recall's
[state directory](#1-state-directory): an empty `visibility.yaml`, which
means every visibility default. The state directory install acts on is
`RECALL_INSTALL_STATE_DIR`. By default it resolves like recall's own state
directory, without the flag: `RECALL_STATE_DIR` when set and non-empty,
else `$XDG_DATA_HOME/recall` when `XDG_DATA_HOME` is set, else
`$HOME/.local/share/recall`. To point install at another state directory,
pass an absolute path:

```
make install RECALL_INSTALL_STATE_DIR="$HOME/recall-state"
```

Install's state directory must be the one the supervised serve uses. If
`supervisor.yaml` sets `serve.state_dir`
([supervised state directory](#supervised-state-directory)), pass that path
as `RECALL_INSTALL_STATE_DIR`; otherwise install reports the file created in
a directory serve never reads.

A relative path is refused before anything is written:
`install: refused: state directory is not an absolute path: <dir>`.

Install writes the file only when it is absent and no connector has ever
been configured in that state directory. It never overwrites an existing
`visibility.yaml`, whatever its content:

| State directory | Install prints | `visibility.yaml` |
|---|---|---|
| `visibility.yaml` already present | `install: kept the existing <state>/visibility.yaml (never overwritten)` | Untouched |
| No `visibility.yaml`, and not a connector deployment | `install: created <state>/visibility.yaml (empty: visibility defaults)` | Created empty (the state directory too, when missing) |
| No `visibility.yaml`, in a connector deployment | The warning below, on stderr | Not created |

A connector deployment is a state directory with an instance in
[`connectors.yaml`](#3a-connectorsyaml-and-the-jsonl-format), enabled or
not, or with the enforcement latch set
([a connector deployment is permanent](#a-connector-deployment-is-permanent)).
There, a missing `visibility.yaml` is never recreated, so deleting it never
silently turns into an empty file. Install warns instead and goes on:

```
install: warning: <state>/visibility.yaml not created: the state directory is a connector deployment, or install cannot establish that it is not one; non-admin reads stay refused (visibility config missing) until the operator writes the file
```

Until the file exists, every non-admin query and membership read
(`recall poster conversations`, `recall conversation members`) is refused
with `visibility config missing`; poster reads keep answering. The one action is to write
`<state>/visibility.yaml` yourself, at the path the warning names, with
the content your deployment needs. A one-shot CLI command reads it at once.
A running `recall serve` reads it at its next start, so restart serve
(`recall supervise restart serve` under the [supervisor](#supervisor)).

When install cannot establish that the state directory is not a connector
deployment, it treats it as one: same warning, no file. This happens, for
example, with an invalid `connectors.yaml`, with a missing `connectors.yaml`
while the database holds instance data, or with a database that cannot be
read.

Install never creates or migrates recall's database. It reads the latch
read-only: a missing database, or one whose schema predates the latch,
counts as latch unset. With a `visibility.yaml` present, install does not
open the database at all. Opening an existing database read-only may
leave empty `recall.db-wal` and `recall.db-shm` files beside it; the
database itself is unchanged.

The keys, the defaults an empty file means, and the missing-file rule are
in [`visibility.yaml`](#3d-visibilityyaml).

If the step fails on an I/O error (for example, the state directory cannot
be created), it writes nothing, and install stops after the files it has
already replaced and names them:
`install: aborted: visibility.yaml step failed; already replaced: <targets>`.

### Read back the installed commit

```
go version -m ~/.local/bin/recall
```

Among the `build` lines, `vcs.revision` is the commit the binary was built
from: HEAD's commit at install (`git rev-parse HEAD`), which is local
`main`'s or the release tag's. `vcs.modified` is `false` for a clean build
and `true` when untracked files were present.

### Checkout state

Install checks the checkout before it writes anything:

| Checkout state | Install |
|---|---|
| HEAD's commit is neither local `main`'s nor an annotated `vX.Y.Z` release tag's | Refuses and changes nothing |
| Tracked files have staged or unstaged changes | Refuses, lists the paths and changes nothing |
| The install directory is inside the checkout | Refuses and changes nothing |
| Only untracked files differ | Proceeds, warns, and the build records `vcs.modified=true` |
| Clean | Records the commit, `vcs.modified=false` |

HEAD's commit is accepted when local `main` points to it or when an
annotated release tag points to it, as
[release step 3](../release.md#3-tag-and-push) creates: a `git tag -a` tag
named exactly `vMAJOR.MINOR.PATCH` (`v0.1.1`, not `v0.1.1-rc1` or
`v00.1.1`). A lightweight tag does not count, and neither does a tag of
another tag: the annotated tag must tag the commit directly. With the tag,
local `main` may be older or missing. HEAD may sit on the accepted commit
under any branch name or detached. Once the checkout passes, install names
what it accepted HEAD as:

```
install: checkout at main <commit> (modified=<true|false>)
install: checkout at tag vX.Y.Z <commit> (modified=<true|false>)
```

With local `main` present, a HEAD at any other commit is refused with:

```
install: refused: HEAD <commit> is not main <commit> and no annotated release tag v<MAJOR>.<MINOR>.<PATCH> points at it
```

With no local `main`, a HEAD that no release tag points at is refused with:

```
install: refused: local branch main does not resolve to a commit and no annotated release tag v<MAJOR>.<MINOR>.<PATCH> points at HEAD
```

Gitignored files do not count: they neither refuse, warn nor mark the build
modified. The untracked-files warning reads:

```
install: warning: untracked files present; the build will be marked modified (vcs.modified=true):
```

followed by one path per line.

An install directory inside the checkout is refused with:

```
install: refused: install directory is inside the checkout: <dir>
```

The supervisor assets' locations are checked the same way, before anything
is written. Each of these refuses and changes nothing:

| Problem | Refusal |
|---|---|
| The autostart directory is relative | `install: refused: autostart directory is not an absolute path: <dir>` |
| The autostart directory is inside the checkout | `install: refused: autostart directory is inside the checkout: <dir>` |
| The config path is relative (check `XDG_CONFIG_HOME` and `HOME`) | `install: refused: supervisor config path is not an absolute path: <path> (check XDG_CONFIG_HOME and HOME)` |
| The config path is inside the checkout | `install: refused: supervisor config is inside the checkout: <path>` |
| The install directory holds a newline, `"`, a backtick, `$`, `\` or `%` | ``install: refused: install directory cannot be quoted in the autostart entry's Exec line (it holds a newline, ", `, $, \ or %): <path>`` |
| A supervisor asset is missing from the checkout | `install: refused: deploy asset missing from the checkout: deploy/<name>` |

### Reinstall

Follow the [release procedure](../release.md) to validate and tag the commit,
stop the supervisor, back up the stopped state directory, install from the
tag, start and check the installed version. Local `main` need not be updated
to install an annotated release tag. Keep the supervisor and other writers
stopped between the backup and install; the
[backup step](../release.md#4-stop-and-back-up) protects Topics through
forward-only migrations.
The new binary is written in full to a temporary file in the install
directory and renamed over `recall`, so a running process never sees a
partially written binary. Install
starts, stops and restarts nothing: a running supervisor, respawn loop and
`recall serve` keep the binary and scripts they started with. So does each
bot's running `recall mcp-stdio` bridge: a bot runs the new bridge once its
MCP client launches it again, in a new session or after a bot restart.

After the stopped-state backup and install, use the start command as in
[release step 5](../release.md#5-install-from-the-tag). Install prints this
restart reminder for the directory it installed to:

```
install: restarted nothing; to run the new version: <dir>/recall supervise stop && <dir>/recall-supervise-start
```

### Temporary install space

Install leaves no binary or build scratch in the checkout. Linked worktrees
and other checkouts with a `.git` file build from a private full source copy
at `<install directory>/.recall.source.XXXXXXXXXX/tree`. Reserve space beside
the destination binary for the whole working tree, including untracked and
ignored files; GNU `cp` uses copy-on-write when the filesystem supports it.

The copy must be removed before any installed file is replaced; cleanup
failure aborts and names the directory. Exit and interruption cleanup also
remove the copy and temporary install files. SIGKILL or a cleanup I/O failure
can leave `.recall.source.*` directories or `.<name>.install.*` files behind.

---

## Install troubleshooting

Use `recall status` and the [logs](#logs) to match the symptom below.

| Symptom | Remedy |
|---------|--------|
| Instance `auth`; ingest `not_operational` (`connector instance "work": auth error`) | Check the token and secrets file as in [Rate limited and `auth`](#rate-limited-and-auth). |
| After declaring the Slack instance and restarting serve, ingest is still `not_operational` with `no ingest source configured` | Check `connectors.yaml` in the [state directory](#1-state-directory): it is missing or lists no instance. [Declare the instance](#step-3-declare-the-instance), or fix the file named by a `config problem:` line, then run `recall supervise restart serve`. |
| `admin secret: rejected`; stderr says `secrets file "<path>" not loaded: group or other permission bits are set` | Follow [Secrets file states](#secrets-file-states), then [restart serve](#when-a-change-takes-effect). |
| Chunking stalls; `chunker.log` has `exceeds the available context size` | Check the [context cap](#keys) (`--ctx-size 16384` or more) and follow [Chunk and summary worker log lines](#chunk-and-summary-worker-log-lines) to apply the fix. |
| `caller identity missing` | Pass `--principal <instance>:<ID>`. For a bot, check its [entry](#step-2-the-entry) with `claude mcp get recall` in its directory, then [restart the bot](#step-4-restart-the-bot). |
| A bot gets `caller not recognized` | Its ID is not a known bot of a configured instance. Take the ID from [the bot poster list](#step-1-find-the-bots-poster-id). |
| A bot's recall tool returns `recall serve unavailable, retrying` | Follow [Bots across serve restarts and reboots](#bots-across-serve-restarts-and-reboots). |
| A bot's recall tool fails with `missing required resultType` | Its `recall mcp-stdio` bridge predates v0.1.1, and its Claude Code (2.1.291 or later) speaks MCP revision 2026-07-28. [Reinstall](#reinstall), then restart the bot. |
| `visibility config missing` | [Restore or create `visibility.yaml`](#invalid-or-deleted-file), then restart serve. |
| Embedder log has `Using CPU instead`, `DriverError` or `CUDA_ERROR` | Follow [GPU attempt and proof](#step-2-gpu-attempt-and-proof): check the [embedder arguments](#config-file), CUDA runtime and MIG device. Use its shared-mode batch limit on a 24 GB device. |
| A child shows `port_conflict` | [Find the port holder](#port-conflicts). |
| chunker `not_started`, `nvidia-smi -L lists no GPU or MIG device besides the embedder's` | Follow the [health-check remedy](#health-check) for `dedicated` mode, then [stop and start the supervisor](#start-stop-and-restart). |
| No child starts | Find the `supervisor config "<path>" refused: <problem>` line in [loop.log](#logs) and fix the key named by the [refusal](#refusal). |

## Supervisor

The recall supervisor keeps three children running: `recall serve` and its
two sidecars, the embedder (embedding model) and the chunker (chunking
model). A respawn loop keeps the supervisor running. The supervisor reads its
launch parameters from its own config file at every start. It is CLI-only;
the command reference is [`recall supervise`](../reference/operator-commands.md#recall-supervise-cli-only).

Requirements: bash 5.1 or newer as the first `bash` on
`/usr/local/bin:/usr/bin:/bin`, and `flock` and `setsid` from util-linux.
Check the bash version with:

```
env -i PATH=/usr/local/bin:/usr/bin:/bin bash --version
```

### Config file

Location:

- `$XDG_CONFIG_HOME/recall/supervisor.yaml`
- `~/.config/recall/supervisor.yaml` when `XDG_CONFIG_HOME` is unset or empty

The file lives in the config directory, outside the state directory (§1) and
outside every checkout. It holds launch parameters only and never a secret.
Live, host-specific paths belong only in your own `supervisor.yaml`, never in
the repo, the template or the docs.
Edits apply at the next supervisor start; a running supervisor does not reload
the file.

The repo ships a commented template, `deploy/supervisor.yaml`. `make install`
creates the config file from it when none exists and never overwrites an
existing one (see [Supervisor assets](#supervisor-assets)), so edit the
installed copy rather than writing the file by hand. The template leaves the
required `embedder` and `chunker` keys empty, so the supervisor refuses it
(`empty value`) until you fill them in.

#### Keys

The five keys marked required must be present with a value; every other key
is optional, and an absent optional key takes its default. Durations are Go
duration strings such as `90s`, `10m` or `1h30m`.

| Key | Format | Default |
|-----|--------|---------|
| `serve.state_dir` | Absolute path | recall's state-directory rules without a flag (§1): `RECALL_STATE_DIR`, otherwise the XDG data default |
| `serve.mcp_port` | Integer, 1-65535 | `7318` |
| `embedder.binary` | Absolute path of the embedding sidecar's executable | Required |
| `embedder.model` | Absolute path of the recall-owned hub cache root holding the embedding model | Required |
| `embedder.model_id` | Hub model ID, such as `Qwen/Qwen3-Embedding-0.6B`; never a local path (may not start with `/`, `.` or `~`); surrounding whitespace is trimmed. Must equal `embedding_model` in `model_config.yaml` (see [Model identity](#model-identity)) | Required |
| `embedder.port` | Integer, 1-65535 | `8080` |
| `embedder.device` | One GPU or MIG device UUID as `nvidia-smi -L` prints it: `GPU-<uuid>` or `MIG-<uuid>`. Checked against `nvidia-smi -L` at every embedder launch: an unlisted device holds the embedder back (`not_started`, see [Health check](#health-check)) and is never replaced by another | None: at every embedder launch, the first MIG device `nvidia-smi -L` lists, else its first GPU |
| `embedder.runtime_lib_dir` | Absolute path of a CUDA runtime library directory; its own entries must include no `libcuda.so*` | None |
| `embedder.args` | List of extra arguments, one non-empty item each | None |
| `chunker.binary` | Absolute path of the chunking sidecar's executable | Required |
| `chunker.model` | Absolute path of the chunking model; for a split model, its first part | Required |
| `chunker.port` | Integer, 1-65535 | `8081` |
| `chunker.device_mode` | Where the chunker runs: `cpu`, `dedicated` (a GPU or MIG device of its own) or `shared` (the embedder's device). See [§5](#5-chunking-sidecar-chunker) | `cpu` |
| `chunker.device` | One GPU or MIG device UUID as `nvidia-smi -L` prints it, only with `chunker.device_mode` `dedicated`, and never the same as `embedder.device`. Checked against `nvidia-smi -L` at every chunker launch: an unlisted device, or one that overlaps the embedder's, holds the chunker back (`not_started`) and is never replaced by another | None: at every chunker launch, the first device that does not overlap the embedder's (see [Device rule](#device-rule)) |
| `chunker.runtime_lib_dir` | Absolute path of a CUDA runtime library directory; its own entries must include no `libcuda.so*` | None |
| `chunker.args` | List of extra arguments, one non-empty item each, holding no llama-server device flag (see below) | None |
| `readiness_bound` | Positive duration | `5m` |
| `heartbeat_interval` | Positive duration | `10s` |
| `heartbeat_staleness` | Positive duration, greater than `heartbeat_interval` | 3 × the effective `heartbeat_interval` (`30s` with the default interval) |
| `log_dir` | Absolute path | `logs` inside the effective state directory |

The `serve.`, `embedder.` and `chunker.` keys sit under `serve:`,
`embedder:` and `chunker:` mappings; the other keys are top-level.
`serve.mcp_port` is the loopback port of the supervised `recall serve`'s MCP
surface (see `--mcp-port`, §6). `serve.mcp_port`, `embedder.port` and
`chunker.port`, defaults included, must all differ.

A filled-in `embedder` and `chunker` section looks like this. The
`<...>` values are placeholders for absolute paths on your host; the
directory layout under `<recall sidecar dir>` is the one
[provisioning](#provisioning) creates:

```yaml
embedder:
  binary: <absolute path of the GPU build of text-embeddings-router>
  model: <recall sidecar dir>/hub
  model_id: Qwen/Qwen3-Embedding-0.6B
  # device: MIG-<uuid>
  # runtime_lib_dir: <recall sidecar dir>/cuda-runtime
  args: ["--dtype", "float32", "--max-batch-tokens", "8192", "--max-batch-requests", "1"]

chunker:
  binary: <absolute path of llama-server>
  model: <recall sidecar dir>/chunker/qwen2.5-7b-instruct-q5_k_m-00001-of-00002.gguf
  # device_mode: dedicated
  # runtime_lib_dir: <recall sidecar dir>/cuda-runtime
  args: ["--ctx-size", "16384", "--parallel", "1", "--threads", "8"]
```

The supervisor owns the chunker's device: it adds llama-server's
`--n-gpu-layers` itself and sets the chunker's `CUDA_VISIBLE_DEVICES` from
`chunker.device_mode` (see [§5](#5-chunking-sidecar-chunker)). So
`chunker.args` holds none of llama-server's device flags: `-ngl`,
`--gpu-layers`, `--n-gpu-layers`, `-dev`, `--device`, `-mg`, `--main-gpu`,
`-ts`, `--tensor-split`, `-sm` or `--split-mode`, as `<flag> <value>` or
`<flag>=<value>`. In `cpu` mode only, `--n-gpu-layers 0` (or `-ngl` or
`--gpu-layers` with `0`) and `--device none` (or `-dev none`) are accepted
and change nothing. Any other device flag is refused (see
[Refusal](#refusal)).

`chunker.args` caps the chunker's memory and threads:

- `--ctx-size 16384`: without it, llama-server sizes its context as the
  model's training context times its automatic slot count, which for this
  model is tens of GB of memory. Do not go below 16384. A chunking request
  larger than the context is refused (`request (<n> tokens) exceeds the
  available context size` in `chunker.log`); recall then splits it into
  smaller requests and logs it (see
  [Chunk and summary worker log lines](#chunk-and-summary-worker-log-lines)).
- `--parallel 1`: keeps the whole context in one slot.
- `--threads 8`: without it, llama-server can start one thread per CPU it
  detects, which in a VM or container may be the physical host's count.
  Size it to your host, well under its CPU count. It matters little in the
  GPU modes.

With these caps the chunker uses about 7 GB of RAM in `cpu` mode, or about
6 GB of its device's memory in a GPU mode.

The `embedder.args` above are the ones to use for TEI's flashless GPU build
on a 24 GB device with the chunker in `cpu` or `dedicated` mode; `shared`
mode on a 24 GB device takes `"--max-batch-tokens", "4096"` instead (see
[§5](#5-chunking-sidecar-chunker)); that limit is below the
[Topic query deployment rule](#topic-query-deployment-rule) for values and queries. With no `embedder.args`, TEI runs
float16 at its default `--max-batch-tokens` of 16384, and the embedder died
at model warm-up with `CUDA_ERROR_INVALID_VALUE`. With `--dtype float32` at
16384 it ran out of memory (`CUDA_ERROR_OUT_OF_MEMORY`). `--dtype float32`
and `--max-batch-requests 1` with a `--max-batch-tokens` from 2048 to 8192
pass warm-up; other combinations were not tried. `--max-batch-requests 1`
makes TEI embed one request at a time, which lowers throughput.

`--max-batch-tokens` (N) sets the embedder's peak device memory, which
grows with the square of N. The embedder reaches that peak at warm-up and
again on every input of N tokens or more, so a memory budget counts the
peak; at rest it holds about 2.7 GB whatever N is. Measured with the other
two arguments above:

| `--max-batch-tokens` | Embedder peak |
|---|---|
| 2048 | about 3.8 GB |
| 4096 | about 7 GB |
| 6144 | about 12 GB |
| 7168 | about 16 GB |
| 8192 | about 20 GB, estimated from the rows above |

N also caps each input at N tokens: TEI truncates longer inputs without
telling recall. Items and queries stay well under 4096 tokens; on one live
install about 6% of chunks exceed 4096 tokens and about 2% exceed 8192.
With `--max-batch-requests 1`, N does not slow inputs shorter than N, and
on that install 4096 embedded about 39% faster overall than 8192, because
it truncates the longest chunks. On any device, pick N so that its peak
fits beside whatever else uses the device, such as the chunker in
`shared` mode.

#### Refusal

When the file is missing or invalid the supervisor starts no child, writes
exactly one line, and exits non-zero:

```
supervisor config "<path>" refused: <problem>
```

`<path>` is the config file's path, quoted. `<problem>` is one fixed label from
the table below. The line never carries a configured value, a parser message,
or any other text copied from the file. When a file has several problems, the line reports the one
that comes first in this table, wherever the problems sit in the file:

| `<problem>` | Meaning |
|-------------|---------|
| `file missing` | No file at the config path |
| `file unreadable` | The file exists but cannot be read |
| `not parsable as YAML` | The content is not YAML, repeats a key, or holds more than one document |
| `unknown key` | A key the schema above does not list |
| `value of the wrong type` | `serve`, `embedder`, `chunker` or the whole file is not a mapping; an `args` key is not a list or holds a list or mapping item; or another value is a list or mapping instead of a single value |
| `empty value` | A key with no value (`key:`, `null`, `~`, or blank text), or an empty `args` item |
| `required key missing` | One of `embedder.binary`, `embedder.model`, `embedder.model_id`, `chunker.binary` or `chunker.model` is absent |
| `path not absolute` | A path key (`serve.state_dir`, `log_dir`, `embedder.binary`, `embedder.model`, `embedder.runtime_lib_dir`, `chunker.binary`, `chunker.model` or `chunker.runtime_lib_dir`) is a relative path |
| `port outside 1-65535` | `serve.mcp_port`, `embedder.port` or `chunker.port` is not an integer from 1 to 65535 |
| `malformed duration` | A duration key does not hold a Go duration string |
| `duration not positive` | A duration key is zero or negative |
| `embedder.model_id is a local path, not a hub model ID` | `embedder.model_id` starts with `/`, `.` or `~` |
| `embedder.device not a GPU or MIG UUID` | `embedder.device` is not exactly one `GPU-<uuid>` or `MIG-<uuid>` |
| `chunker.device not a GPU or MIG UUID` | `chunker.device` is not exactly one `GPU-<uuid>` or `MIG-<uuid>` |
| `chunker.device_mode not one of cpu, dedicated, shared` | `chunker.device_mode` holds another value |
| `heartbeat_staleness not greater than heartbeat_interval` | The effective `heartbeat_staleness` does not exceed the effective `heartbeat_interval` |
| `serve.mcp_port, embedder.port and chunker.port not distinct` | Two of the three effective ports are equal |
| `chunker.device set without chunker.device_mode dedicated` | `chunker.device` is set while the effective `chunker.device_mode` is `cpu` or `shared` |
| `chunker.device equals embedder.device; sharing the embedder's device is chunker.device_mode shared` | `chunker.device` and `embedder.device` name the same device, ignoring case |
| `chunker.args holds a device flag chunker.device_mode does not allow` | `chunker.args` holds a llama-server device flag (see [Keys](#keys)) in `dedicated` or `shared` mode; in `cpu` mode, one other than `--n-gpu-layers 0` and `--device none` in any of their spellings, or a device flag with no value after it |
| `embedder.runtime_lib_dir directly holds a libcuda.so* entry` | An entry directly in `embedder.runtime_lib_dir` has a name starting `libcuda.so`; subdirectories are not looked at, and a directory that cannot be listed passes this check |
| `chunker.runtime_lib_dir directly holds a libcuda.so* entry` | The same check for `chunker.runtime_lib_dir` |

A file that passes every check above can still be refused when it omits
`serve.state_dir` and no default state directory resolves (see §1). The
supervisor then starts no child, writes this one line, and exits non-zero:

```
supervisor config "<path>": no default state directory resolvable; set serve.state_dir to an absolute path
```

Fix the named problem and start the supervisor again.

### Start, stop and restart

Start the supervisor with the start command, installed beside `recall`:

```
~/.local/bin/recall-supervise-start
```

It returns at once, printing
`recall-supervise-start: started the recall respawn loop in a new session (log: <path>)`.
It clears the stop marker left by a `recall supervise stop`, then starts the
respawn loop detached from your terminal, in a new session, with a minimal
environment (see [Start command environment](#start-command-environment)).
The loop runs `recall supervise run`, and the supervisor launches the
embedder, the chunker and `recall serve` (see
[Children and start order](#children-and-start-order)). When a loop is already
running, the start command prints that it `keeps running and nothing new was
started`, and exits 0.

Stop the loop, the supervisor and everything it started:

```
recall supervise stop
```

Stop waits until the supervisor and every child are down (serve is stopped
first, then the chunker, then the embedder; the same order applies to
children left running by a supervisor that died), then prints what it stopped and
`stop marker set; nothing is relaunched until the next start`. The
loop sees the stop marker and exits. Nothing is relaunched until you run the
start command again or the autostart entry runs it at your next login. Stop
works when no supervisor is running and when `supervisor.yaml` is missing or
invalid.

Restart one child under a running supervisor:

```
recall supervise restart serve
recall supervise restart embedder
recall supervise restart chunker
```

The supervisor stops the named child and launches it again at once; the
other children keep running. The command prints
`<child> restarted: pid <old> -> pid <new>`. With no supervisor running it
exits 1 with `recall: supervise restart: no recall supervisor is running`.
When a sidecar cannot be launched (see [Port conflicts](#port-conflicts)), the
command exits 1 with
`recall: supervise restart: <child> was not launched: <reason>; the supervisor retries it under the restart backoff`.

The global `--state-dir` flag does not apply to any `recall supervise`
command; passing it is refused (see [State directory](#supervised-state-directory)).

#### Bots across serve restarts and reboots

A bot's recall MCP entry runs the stdio bridge,
[`recall mcp-stdio`](../reference/mcp.md#recall-mcp-stdio), which waits
for serve and never exits because serve is down. A bot started before serve,
as at boot, and a bot kept running across `recall supervise restart serve`
or a supervisor stop and start, gets recall once serve is up, with no
`/mcp` reconnect and no bot restart. Until then its recall tool calls return
`recall serve unavailable, retrying: …`; they succeed within a few seconds of
serve's row reading `running`.
If it persists, run `claude mcp get recall` in the bot's directory and
check that the entry's `--mcp-port` matches serve's port.

### Health check

After a start, check the supervisor and serve through the supervised state
directory (`serve.state_dir`, or the default state directory, §1):

```
~/.local/bin/recall-supervise-start
recall status --state-dir <serve.state_dir>
```

A healthy start shows a heartbeat no older than `heartbeat_staleness` and
every child `running`. With no exits recorded, it reads:

```
supervisor: running, last heartbeat <time>
CHILD     STATE    RESTARTS_LAST_HOUR  LAST_EXIT  DETAIL
chunker   running  0                   -          cpu
embedder  running  0                   -          device MIG-<uuid> (GPU 0, MIG device 0)
serve     running  0                   -          -
```

`RESTARTS_LAST_HOUR` and `LAST_EXIT` are kept across supervisor restarts,
so after earlier runs a healthy start shows the restarts of the last hour
and each child's last recorded exit instead of `0` and `-`.

A child shows `waiting` until it answers its health check (see
[Children and start order](#children-and-start-order)). A launched
embedder's `DETAIL` names the device it was launched on (here the first MIG
device of GPU 0; a whole GPU shows as `device GPU-<uuid> (GPU <i>)`), and
`--json` carries the same in the embedder's `device` object (`uuid`, `gpu_index`, and
`mig_device_index` for a MIG device; see the
[surface reference](../reference/surfaces.md#supervisor-block)). A launched
chunker's `DETAIL` says where it runs: `cpu` (here), or in the `dedicated`
and `shared` modes its device in the embedder's form; `--json` carries its
`device_mode` and, in a GPU mode, its `device` object. How to read other
states:

| Status shows | Meaning |
|---|---|
| `supervisor: running` | The supervisor is alive and beating |
| `supervisor: not_running, ... stopped at <time>` | Stopped on purpose (`recall supervise stop`, or a signal to the supervisor) |
| `supervisor: not_running, last heartbeat <time>` with no stop time | The heartbeat is stale: the supervisor died. The child rows show the last state it recorded, which nothing has checked since. The respawn loop relaunches it within 2 minutes. If it stays stale longer, read `loop.log` (see [Logs](#logs)) for why, and run the start command in case no loop is running |
| A child's `LAST_EXIT` `exited while the supervisor was down (status unknown) at <time>` | At its start the supervisor found the child's recorded process gone, as after a pod resume. It relaunched the child under the restart backoff; nothing else is needed once the row reads `running` |
| A child's `LAST_EXIT` `status unknown: adopted at <time>` | The child was [adopted](#relaunch-and-adoption) by a relaunched supervisor and later stopped; a supervisor that did not start a process cannot read its exit status |
| serve `not_started`, `DETAIL` `waiting for the sidecars to become ready` | serve is held until both sidecars are ready or `readiness_bound` expires |
| serve `DETAIL` `started degraded, not ready: <sidecar>[, <sidecar>]` | serve's current process was launched while the named sidecars were not ready. It serves what it can (with the embedder down, see [Query modes while the query path is down](upgrade-and-availability.md#query-modes-while-the-query-path-is-down)) and recovers on its own once they are back |
| A child `backoff`, `DETAIL` `backoff <delay>, next attempt at <time>` | The child exited and waits to be relaunched (see [Relaunch and adoption](#relaunch-and-adoption)) |
| A sidecar `port_conflict`, `DETAIL` `port <n> is held by a process this supervisor did not start; backoff ...` | Another program holds the sidecar's port (see [Port conflicts](#port-conflicts)) |
| A child `not_started`, `DETAIL` `launch failed` | Its executable could not be started; `supervisor.log` has the error |
| embedder `not_started`, `DETAIL` `embedder.device is not listed by nvidia-smi -L; backoff ...` | `nvidia-smi -L` lists devices, but not the one `embedder.device` names. The embedder is not run on another device; fix or remove the key, or restore the device |
| embedder `not_started`, `DETAIL` `nvidia-smi -L lists no GPU or MIG device; backoff ...` | The driver lists no GPU or MIG device, whether or not `embedder.device` is set (conditions: [device selection](../architecture/supervisor.md#16-sidecar-children)) |
| embedder `not_started`, `DETAIL` `nvidia-smi -L could not be run; backoff ...` | `nvidia-smi` could not be found, failed or did not finish (conditions: [device selection](../architecture/supervisor.md#16-sidecar-children)). `supervisor.log` has the cause; for a non-zero exit it quotes `nvidia-smi`'s first output line |
| embedder `not_started`, `DETAIL` `nvidia-smi -L output is not in the recognised format; backoff ...` | The listing has a GPU or MIG line recall does not parse, such as the legacy `MIG-GPU-<uuid>/<gi>/<ci>` form (conditions: [device selection](../architecture/supervisor.md#16-sidecar-children)). `supervisor.log` names the line number and quotes the line |
| embedder `DETAIL` `device <uuid> (GPU <i>[, MIG device <j>])` | The device the embedder's current process was launched on, as `nvidia-smi -L` lists it: its UUID, its GPU index and, for a MIG device, its MIG device index. The operator's GPU proof matches the embedder's process against this device |
| chunker `DETAIL` `cpu` | The chunker's current process was launched in `cpu` mode: on the CPU, with `--n-gpu-layers 0` and every CUDA device hidden from it (an empty `CUDA_VISIBLE_DEVICES`) |
| chunker `DETAIL` `device <uuid> (GPU <i>[, MIG device <j>])` | The chunker's current process was launched in the `dedicated` or `shared` mode on this device, in the embedder's form. The [chunker GPU proof](#chunker-gpu-proof) matches its process against this device |
| chunker `running` or `waiting`, `DETAIL` `-` | The chunker's process was [adopted](#relaunch-and-adoption) from a launch that recorded no device mode. `recall supervise restart chunker` relaunches it under `chunker.device_mode` |
| chunker `not_started` with one of the four embedder device reasons above | `chunker.device_mode` is `dedicated` or `shared`, and the embedder's device cannot be picked for the same reason; the chunker is not placed without it. Fix the cause as for the embedder |
| chunker `not_started`, `DETAIL` `chunker.device is not listed by nvidia-smi -L; backoff ...` | `dedicated` mode: `nvidia-smi -L` does not list the device `chunker.device` names. The chunker is not run on another device; fix or remove the key, or restore the device |
| chunker `not_started`, `DETAIL` `chunker.device overlaps the embedder's device; backoff ...` | `dedicated` mode: `chunker.device` is the embedder's device, a MIG device of it, or the GPU it is a MIG device of. Name another device, remove the key, or use `shared` mode |
| chunker `not_started`, `DETAIL` `nvidia-smi -L lists no GPU or MIG device besides the embedder's; backoff ...` | `dedicated` mode with no `chunker.device`: every listed device overlaps the embedder's. Use `shared` mode on a host with one GPU, with the `embedder.args` [§5](#5-chunking-sidecar-chunker) gives for it, or remove `chunker.device_mode` for the default `cpu` mode |
| A child `stopped` | The child was stopped on purpose; it stays down until the next start |

#### Post-provisioning check

After [provisioning](#provisioning), after a model upgrade and after a pod
resume, check three things. Replace `<embedder.port>` with the configured
port (default `8080`).

1. **Every child is running.** `recall status --state-dir <serve.state_dir>`
   shows `supervisor: running` with a heartbeat no older than
   `heartbeat_staleness`, and `chunker`, `embedder` and `serve` all
   `running`, as in the healthy start above. The chunker's `DETAIL`
   matches `chunker.device_mode`: `cpu`, or a device in a GPU mode.
2. **The embedder serves the configured model.** Both commands print the
   same hub ID, byte for byte (see [Model identity](#model-identity)):

   ```
   curl -fsS http://127.0.0.1:<embedder.port>/info | python3 -c 'import json,sys; print(json.load(sys.stdin)["model_id"])'
   sed -n 's/^embedding_model: *//p' <serve.state_dir>/model_config.yaml
   ```

   serve makes the same comparison when it starts with the embedder ready.
   A serve that [started degraded](#children-and-start-order) skipped it, so
   this check is the one that catches a mismatch. On a mismatch, correct
   `embedder.model_id` or `embedding_model`, then run `recall supervise stop`
   and the start command.
3. **Free space is at or above the 8 GB floor**
   ([Requirement B](../architecture/engineering-best-practices.md#requirement-b--pre-flight-disk-check-before-a-long-suite)):

   ```
   df -h <serve.state_dir>
   ```

   `Avail` should be at least `8.0G`. Free space below the floor is reported
   to the deployment's owner and stops nothing: recall keeps running and
   ingesting. Record the reading in the rollout notes, never in
   a tracked file.

#### MCP attach check

A fresh MCP client session reaches serve through the stdio bridge,
[`recall mcp-stdio`](../reference/mcp.md#recall-mcp-stdio). Status does
not report serve's MCP port; confirm that serve listens on
`serve.mcp_port` (default `7318`) before you attach. The `Process` column
names `recall`:

```
ss -ltnp 'sport = :<serve.mcp_port>'
```

Then start a one-shot session from a new, empty directory that no bot uses
as its working directory, with `--strict-mcp-config`, so the session loads
only the config you give it. Set `D` to the directory's absolute path. Give
the prompt right after `-p`: `--mcp-config` and `--allowedTools` each take a
list of values, so a prompt placed after them is read as one more value.
Read stdin from `/dev/null`: with no terminal on stdin, `claude -p` otherwise
waits for piped input before it starts.

```
D=<absolute path of a new, empty directory>
mkdir "$D"
cat > "$D/recall-check.json" <<'EOF'
{"mcpServers":{"recall":{"command":"recall","args":["mcp-stdio","--mcp-port","7318"]}}}
EOF
(cd "$D" && claude -p "what does recall_status say?" \
   --strict-mcp-config --mcp-config "$D/recall-check.json" \
   --allowedTools "mcp__recall__recall_status,mcp__recall__recall_query" < /dev/null)
rm "$D/recall-check.json"
rmdir "$D"
```

Replace `7318` with `serve.mcp_port` if you changed it. In open mode the
answer reports the query path `operational`, the supervisor `running` and
every child `running`; the ingest path stays `not_operational`, with
`no ingest source configured`, until a connector instance is configured. With connector instances configured, verify each bot
as in [Bot onboarding step 5](#step-5-verify-from-a-neutral-directory).
An answer quoting `recall serve unavailable, retrying` means serve did not
answer on that port: check the `ss` line above and the port in the config.

#### Admin status check

**Operator-only** ([Running the admin status check](#running-the-admin-status-check)).
In a [connector deployment](#a-connector-deployment-is-permanent), status as
admin shows a row for every conversation the connectors include, with each
conversation's fetched and stored counts and its lag. Run it as admin
([Admin through the CLI](#admin-through-the-cli)):

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
  recall status --json --principal-env ADMIN_CALLER --state-dir <serve.state_dir>
```

1. **The caller is admin.** `caller.state` is `admin` (the table's
   `caller: admin` line). Any other state means the value was not the admin
   secret, or `admin_secret.state` is not `present`; the rows shown are then
   not every row.
2. **Fetched equals stored.** For each conversation in `conversations`,
   compare `fetched_count` (messages fetched from the source and not since
   deleted) with `stored_count` (items recall stores for it). Once the row's
   `backfill` is `complete` the two are equal unless something was lost. A
   row still `in_progress` is backfilling; check it again once it reads
   `complete`.
3. **Lag shows freshness.** `lag` is the number of seconds since the
   conversation's newest stored message; `null` when it stores nothing. A
   lag that keeps growing on a conversation that is in use means its
   messages are not arriving.
4. **Request counts show the budget.** For a Slack connector instance,
   each entry in `connectors` carries `request_counts`: per Web API
   `method`, its requests in the last 60 minutes (`last_60_minutes`) and
   its busiest single minute (`busiest_minute`). Compare them with the
   [request budget](#the-request-budget).
5. **Topic values become searchable.** With a resolved embedder, `topics.pending`
   drains as new values are embedded. `topics.failed` counts failed values
   separately; they retry after backoff and never count as pending. A failed
   value with a current-model vector remains searchable. During a model
   upgrade, watch [Topic phase progress](upgrade-and-availability.md#during-the-topic-re-embed-phase)
   separately from pending. The sharing and
   freshness targets are in [How Topics share the embedder](#how-topics-share-the-embedder).

Without `--json` the same values are in the conversation table's `BACKFILL`,
`FETCHED`, `STORED` and `LAG` columns, and the request counts in the
`CONNECTOR METHOD REQUESTS_LAST_60_MINUTES BUSIEST_MINUTE` table. Every field is described in
[Caller-scoped status](../reference/status-callers.md#caller-scoped-status). The
check reads only; it changes nothing.

### Respawn loop

The respawn loop keeps `recall supervise run` running:

- It takes a single-instance lock first. A second loop for the same control
  directory exits at once and starts nothing, so the start command and the
  autostart entry are safe to run when a loop is already running.
- Whenever the supervisor exits, whatever the reason, the loop relaunches it
  unless the stop marker is set. The delay starts at 2 s and doubles after
  each run shorter than 5 minutes, capped at 2 minutes; a run of 5 minutes or
  more starts again from 2 s. A killed supervisor is back within 2 minutes,
  and a supervisor that keeps refusing a broken `supervisor.yaml` is retried
  at a slowing pace, never in a tight loop. The relaunched supervisor adopts
  the children that are still running.
- `recall supervise stop` ends it, also while it waits out a delay.

The loop's log is `loop.log` in the control directory (see [Logs](#logs)).
Each relaunch decision is one line:

```
supervisor (pid <n>) <how it ended> after <duration>; backoff <delay>, next launch at <time>
```

`<how it ended>` is `exited with status <s>` or
`was killed by signal <n> (SIG<name>)`.

Start the loop only with the start command, never by running
`recall-supervise-loop` yourself: the start command clears the stop marker and
detaches the loop with the minimal environment.

### Autostart at login

`make install` puts recall's own autostart entry,
`recall-supervise.desktop`, in `~/.config/autostart/` (or
`$XDG_CONFIG_HOME/autostart`). A desktop session that follows the XDG
autostart convention runs it at login. It runs the start command, so it
clears any stop marker and starts the loop: a `recall supervise stop` lasts
until your next login. To keep recall from starting at login, delete
`recall-supervise.desktop` from that directory; the next `make install` puts
it back.

### Start command environment

The loop, and through it the supervisor, never inherits the environment of
the shell or session that ran the start command. Its environment holds only:

| Variable | Value |
|----------|-------|
| `PATH` | Fixed: `/usr/local/bin:/usr/bin:/bin` |
| `LANG` | Fixed: `C.UTF-8` |
| `HOME` | From the caller; required, and must be an absolute path |
| `XDG_STATE_HOME`, `XDG_CONFIG_HOME`, `XDG_DATA_HOME` | From the caller, when set and non-empty |
| `RECALL_STATE_DIR` | From the caller, when set and non-empty |
| `TMPDIR`, `RECALL_QUERY_LOG`, `RECALL_INVOCATION_LOG_CAP`, `RECALL_SECRETS_FILE` | From the caller, when set and non-empty |

- The XDG variables locate the control directory, `supervisor.yaml` and the
  default state directory. Run `recall supervise stop` and `recall status`
  with the same values as the start, or they look at different files.
- `RECALL_STATE_DIR` gives the default state directory when
  `supervisor.yaml` has no `serve.state_dir`.
- The last row, with `HOME` and `XDG_CONFIG_HOME`, is what the supervisor
  passes on to serve (see [Child environments](#child-environments)).
  `XDG_CONFIG_HOME` and `RECALL_SECRETS_FILE` locate serve's secrets file;
  they name a path, never a secret (see
  [Secrets file location](#secrets-file-location) for why the default location is preferred). serve's
  TEI and LLM endpoints
  are not among them: the supervisor sets them from `embedder.port` and
  `chunker.port`.

A login start runs with the desktop session's environment, not your shell's.
A variable you export only in a shell startup file applies when you run the
start command from that shell, not when the autostart entry runs it at login.
Set what a login start needs in the session environment, or prefer
`serve.state_dir` in `supervisor.yaml` over `RECALL_STATE_DIR`.

### Run in the foreground

`recall supervise run` runs the supervisor in your terminal, without the
respawn loop:

```
recall supervise run
```

It launches the sidecars and `recall serve` and keeps them running until
`recall supervise stop`, `SIGTERM` or `SIGINT` (Ctrl-C). On any of those it
stops every child, serve first, records the stop and exits 0. Nothing
relaunches it when it exits.

Only one supervisor runs per control directory, so a foreground `run` while
the respawn loop's supervisor is running starts nothing and exits 1:

```
recall: supervise run: another recall supervisor is already running; nothing started
```

While the stop marker is set, `run` refuses too (see
[Control directory and stop marker](#control-directory-and-stop-marker)). To
run in the foreground after a `recall supervise stop`, clear the marker only
while no respawn loop holds `loop.lock`, then run:

```
d="${XDG_STATE_HOME:-$HOME/.local/state}/recall/supervisor"
flock -n "$d/loop.lock" rm -f "$d/stop" && recall supervise run
```

If a loop still holds the lock, `flock -n` exits 1 and removes nothing; wait a
few seconds, or run `recall supervise stop` again, and retry.

No loop relaunches a foreground `run`. The next start command or login
autostart starts the respawn loop as usual; while the foreground supervisor is
still running, the loop's supervisor finds the instance lock held and exits,
and the loop retries it after its backoff delay.

### Control directory and stop marker

The supervisor keeps its single-instance lock, its control record and the
stop marker in a control directory that does not depend on `supervisor.yaml`.
The respawn loop keeps its own lock (`loop.lock`) and log (`loop.log`) there
too:

```
${XDG_STATE_HOME:-$HOME/.local/state}/recall/supervisor
```

`recall supervise stop` creates the file `stop` there before it stops
anything. While that marker exists, `recall supervise run` starts nothing and
exits 1:

```
recall: supervise run: recall supervisor explicitly stopped by `recall supervise stop`; nothing started until the start command clears the stop marker <path>
```

Neither `run` nor the respawn loop removes the marker; it stays set until the
start command clears it, whether you run it or the autostart entry does at
login, or you clear it to [run in the foreground](#run-in-the-foreground).
A script can test for it with:

```
[ -e "${XDG_STATE_HOME:-$HOME/.local/state}/recall/supervisor/stop" ]
```

### Supervised state directory

The supervised serve's state directory is `serve.state_dir`. When the key is
absent, the supervisor applies §1 without a flag: `RECALL_STATE_DIR` from the
supervisor's own environment, otherwise the XDG data default. The supervisor
launches serve as:

```
recall serve --state-dir <state dir> --mcp-port <serve.mcp_port>
```

- The global `--state-dir` flag is refused on `recall supervise`, so a flag
  never appears to move the supervised state directory:

  ```
  recall: supervise: --state-dir does not apply; the supervised state directory is serve.state_dir in supervisor.yaml
  ```

- `RECALL_STATE_DIR` never reaches serve's environment; serve receives the
  directory only as its `--state-dir` argument.
- Point `recall status` and other one-shot commands at the same directory,
  for example `recall status --state-dir <serve.state_dir>`.

The supervisor writes its heartbeat and each child's state to
`supervisor/state.json` inside that state directory. To see them, run:

```
recall status --state-dir <serve.state_dir>
```

Its output ends with a supervisor block: whether the supervisor is running,
and each child's state, restarts in the last hour and last exit. It works
while serve is down. The fields are in the
[surface reference](../reference/surfaces.md#supervisor-block).

Status shows no process IDs. To find a child's PID, read it from the state
file, or take the `pid=` of the process listening on the child's port:

```
python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["children"][sys.argv[2]].get("pid"))' \
  <serve.state_dir>/supervisor/state.json embedder
ss -ltnp 'sport = :<embedder.port>'
```

Use `serve`, `embedder` or `chunker` as the child name, and the matching
`serve.mcp_port`, `embedder.port` or `chunker.port`. A child that is not
running has no `pid` in the state file, so the first command prints `None`.

### Children and start order

The supervisor starts its children in this order:

1. **The embedder**, `embedder.binary`, run directly as
   `--model-id <embedder.model_id> --huggingface-hub-cache <embedder.model>
   --hostname 127.0.0.1 --port <embedder.port>` followed by `embedder.args`.
   It is ready once `GET /info` on its port answers 2xx.
2. **The chunker**, `chunker.binary`, run directly as
   `--model <chunker.model> --host 127.0.0.1 --port <chunker.port>` followed
   by `chunker.args`, then `--n-gpu-layers 0` in `cpu` mode or
   `--n-gpu-layers 999` in the `dedicated` and `shared` modes. In those two
   modes the device is picked from `nvidia-smi -L` before every launch (see
   [§5](#5-chunking-sidecar-chunker)). It is ready once `GET /health` on its
   port answers 2xx (it answers 503 while the model loads).
3. **serve**, launched as soon as both sidecars are ready. If
   `readiness_bound` (default `5m`, measured from the supervisor's start)
   expires first, serve is launched anyway and starts degraded: status shows
   `started degraded, not ready: <sidecar>[, <sidecar>]` on serve's row.
   Until then serve shows `not_started` with
   `waiting for the sidecars to become ready`.

A child counts as ready only when the answer comes from a listening socket
the child itself owns. serve is pointed at the sidecars through its
environment, on the configured `embedder.port` and `chunker.port` (see
[Child environments](#child-environments)).

The supervisor runs only `recall` itself and the two configured binaries; it
never runs an external sidecar start script. Starting a sidecar needs no
network: the embedder loads its model from the hub cache at `embedder.model`
and every model-hub lookup it attempts fails locally, and the chunker loads
the local file `chunker.model`. [Provisioning](#provisioning) puts both
models in place before the sidecars need them.

Each child has its own relaunch policy:

- A sidecar that exits is relaunched on its own. serve is never stopped or
  relaunched because of a sidecar; it reports the sidecar as down on its
  status surfaces and recovers once the sidecar is ready again.
- Once serve has been launched, the readiness wait never applies again. A
  later serve relaunch happens at once; if a sidecar is not ready at that
  moment, serve's row shows `started degraded` naming it.
- `recall supervise restart serve` while serve is held ends the wait and
  launches serve at once.

### Port conflicts

Before every sidecar launch the supervisor checks the sidecar's port. Any
process listening there at that moment is one the supervisor did not start,
including a sidecar you started by hand; only a sidecar the supervisor
started itself and finds still running when it starts is taken over (see
[Relaunch and adoption](#relaunch-and-adoption)). When a process is listening
on the port:

- the sidecar shows `port_conflict` with
  `port <n> is held by a process this supervisor did not start`;
- the supervisor never signals or kills that process and never starts a
  second sidecar on the port;
- serve is not held for it: once `readiness_bound` expires serve starts
  degraded, naming the sidecar;
- the supervisor checks again under the restart backoff and launches the
  sidecar as soon as the port is free. Each check is one line in
  `supervisor.log`:

  ```
  <child> not launched (<reason>); backoff <delay>, next attempt at <time>
  ```

To clear a conflict, stop the other program yourself, or set a free
`embedder.port` or `chunker.port` in `supervisor.yaml` and restart the
supervisor (`recall supervise stop`, then the start command). To find the
holder:

```
ss -ltnp 'sport = :<port>'
```

After stopping the holder, `recall supervise restart <sidecar>` launches the
sidecar at once instead of waiting for the next check.

serve's own port is handled differently: serve cannot bind a port another
process holds, exits, and is relaunched under backoff (see below). The other
process is never signalled.

### Relaunch and adoption

- **Relaunch timing.** When a child exits without being asked to, the
  supervisor relaunches it after a backoff: 2 s after the first quick exit,
  doubling with each further consecutive quick exit (2 s, 4 s, 8 s, 16 s,
  32 s, 64 s), capped at 2 minutes. A child that ran for at least 5 minutes
  before exiting starts again from 2 s, and so does a child you restart
  with `recall supervise restart <child>`. Nothing else resets the count:
  it is kept in the supervisor's state file across supervisor restarts,
  `recall supervise stop` and the start command, so a child that exits
  quickly after a fresh start can wait up to 2 minutes. Each decision is one
  line in `supervisor.log`:

  ```
  <child> exited (<exit description>); backoff <delay>, next attempt at <time>
  ```

- **Readiness.** serve counts as ready once it answers HTTP on
  `127.0.0.1:<serve.mcp_port>` from a listening socket it owns; the sidecars
  once their health endpoint answers 2xx from a socket they own.
- **Adoption.** Children do not die with the supervisor. When the supervisor
  stops unexpectedly, the next `recall supervise run` recognises the children
  it started and supervises them again instead of launching second copies.
- **Never kills an unknown process.** The supervisor and `recall supervise
  stop` signal only processes the supervisor started, checked by PID and
  process start time. A recorded PID that now names another process is never
  signalled.
- **Stop grace.** Stopping a child sends `SIGTERM`, then `SIGKILL` if it has
  not exited 35 s later; serve's own drain (§6) finishes inside that grace.

### Child environments

No child inherits the supervisor's environment. Each child's environment is
built from nothing and holds exactly the variables listed for it, and nothing
else. A passed-through variable is copied by its exact name, and only when it
is set and non-empty in the supervisor's environment. A derived variable is
set by the supervisor from `supervisor.yaml` or the launch. The supervisor
reads and passes no secret.

serve:

| Variable | Value |
|----------|-------|
| `HOME` | Passed through |
| `PATH` | Fixed: `/usr/local/bin:/usr/bin:/bin` |
| `LANG` | Fixed: `C.UTF-8` |
| `TMPDIR` | Passed through |
| `RECALL_TEI_ENDPOINT` | Derived: `http://127.0.0.1:<embedder.port>` |
| `RECALL_LLM_ENDPOINT` | Derived: `http://127.0.0.1:<chunker.port>` |
| `RECALL_QUERY_LOG` | Passed through |
| `RECALL_INVOCATION_LOG_CAP` | Passed through |
| `XDG_CONFIG_HOME` | Passed through (locates the secrets file; a path, never a secret) |
| `RECALL_SECRETS_FILE` | Passed through (the secrets-file path override; never a secret) |

`RECALL_CONNECTOR_BASE_URL` (see [Starting `recall serve`](#6-starting-recall-serve))
is never passed, so supervised serve always calls the connectors' production
URLs.

The embedder:

| Variable | Value |
|----------|-------|
| `HOME` | Passed through (the GPU runtime keeps its per-user cache there) |
| `PATH` | Fixed: `/usr/local/bin:/usr/bin:/bin` |
| `LANG` | Fixed: `C.UTF-8` |
| `HF_ENDPOINT` | Fixed: a closed loopback URL (`http://127.0.0.1:1`), so every model-hub lookup fails locally with no network traffic |
| `LD_LIBRARY_PATH` | Derived: `embedder.runtime_lib_dir`, and nothing else; absent when the key is unset |
| `CUDA_VISIBLE_DEVICES` | Derived: the UUID of the device chosen from `nvidia-smi -L` for this launch (`embedder.device` when set and listed, else the first listed MIG device, else the first listed GPU). Always set: with no usable device the embedder is not launched |

The chunker:

| Variable | Value |
|----------|-------|
| `HOME` | Passed through, in every mode `cpu` included (a CUDA build without native kernels for its GPU compiles them at its first launch and keeps them in the driver's per-user cache, `~/.nv/ComputeCache`, for later launches) |
| `PATH` | Fixed: `/usr/local/bin:/usr/bin:/bin` |
| `LANG` | Fixed: `C.UTF-8` |
| `LD_LIBRARY_PATH` | Derived: `chunker.runtime_lib_dir`, and nothing else; absent when the key is unset |
| `CUDA_VISIBLE_DEVICES` | Derived from `chunker.device_mode`. `cpu`: set and empty, which hides every CUDA device, so even a CUDA build of llama-server sees none (a Vulkan or SYCL build ignores it, see [§5](#5-chunking-sidecar-chunker)). `dedicated` and `shared`: the UUID of the device chosen from `nvidia-smi -L` for this launch (see [Device rule](#device-rule)). Always set: in a GPU mode with no usable device the chunker is not launched |

Only the sidecars get a library search path: the embedder only
`embedder.runtime_lib_dir`, the chunker only `chunker.runtime_lib_dir`. No
child's library search path ever includes a CUDA `compat` directory: nothing
else can add one, and a `runtime_lib_dir` that directly holds a
`libcuda.so*` entry is refused (see [Refusal](#refusal)).

Supervised serve reads the [Slack connector](#3f-the-slack-connector)'s user
token from the secrets file, never from its environment.

### Logs

Logs go to `log_dir` (default: `logs` inside the state directory):

- `supervisor.log` — the supervisor's own decisions: launches, readiness,
  exits, backoff, adoption and stops;
- `serve.log` — serve's stdout and stderr, including the
  [chunk and summary worker lines](#chunk-and-summary-worker-log-lines);
- `embedder.log` and `chunker.log` — each sidecar's stdout and stderr.

The respawn loop's log is `loop.log` in the control directory
(`${XDG_STATE_HOME:-$HOME/.local/state}/recall/supervisor/loop.log`): the
loop's starts, relaunch decisions and exits, plus anything the supervisor
writes to its stdout and stderr, such as a `supervisor.yaml` refusal line.

Each log rotates at 4 MB into `<name>.log.1` (newest) to `<name>.log.3`
(oldest), so a log keeps at most four files. All recall-supervised logs
together stay within a 100 MB total budget.

The supervisor enforces the child log caps, so they hold only while a
supervisor runs. A child left running after its supervisor crashed writes to
its log uncapped until the next `recall supervise run` adopts it.

---

## 1. State directory

`recall` keeps all persistent state in a single directory on the host.
Resolution order (first non-empty wins):

1. `--state-dir <path>` flag passed to every `recall` subcommand. Given
   empty or whitespace-only, the flag is refused, not skipped (see the
   [global flags](../reference/surfaces.md#cli-recall))
2. `RECALL_STATE_DIR` environment variable
3. Default: `$XDG_DATA_HOME/recall` when `XDG_DATA_HOME` is set, otherwise
   `$HOME/.local/share/recall`

The directory is created automatically if it does not exist. `recall status`
also creates an empty `recall.db` in a state directory that has none. All
subsequent paths in this guide are written relative to the chosen state
directory. Its
root holds the database (`recall.db`), [`model_config.yaml`](#2-model_configyaml),
the optional [`topics.yaml`](#3g-topicsyaml) and, when connector instances are
configured, [`connectors.yaml`](#3a-connectorsyaml-and-the-jsonl-format).

### Backup rule

Stop `recall serve` before copying the state directory. A raw file copy of a
running WAL database is not a supported backup path. The database file is
`recall.db` inside the state directory; both that file and the WAL files
(`recall.db-wal`, `recall.db-shm`) must be captured in the same copy
operation while the process is stopped.

Topics cannot be rebuilt from any source, so a backup of the state directory
is their only protection.
Back up only by copying the stopped state directory, SQLite's backup API or `VACUUM INTO`; never by an SQL dump and restore.
An SQL dump and restore can renumber the internal rows by which the vector
index locates its data. Once clean-up has deleted chunks and left gaps,
that breaks the restored Topic vectors.
A message re-ingest, a connector cycle and a model upgrade preserve stored
Topic keys and values.

---

## 2. `model_config.yaml`

`recall serve` reads `model_config.yaml` from the root of the state directory
on every startup. The file must exist and be valid before the store is opened.
No upgrade state is written until after the file is accepted.

### Schema

```yaml
embedding_model: Qwen/Qwen3-Embedding-0.6B
```

The only required field is `embedding_model`. Its value is the embedding
model's hub ID, the same value as `embedder.model_id` in `supervisor.yaml`
(see [Model identity](#model-identity)). serve compares it byte for byte
against the model identity the embedder reports.

### Four startup-refusal cases

`recall serve` prints one of the following to stderr and exits non-zero when
the config is invalid. In no case does the process enter upgrade mode or write
to the database.

| Case | Trigger | Error text (verbatim) |
|------|---------|----------------------|
| (i) Missing file | `model_config.yaml` absent from the state directory | `model_config.yaml is missing: expected at <absolute-path>` |
| (ii) Unparsable | File exists but is not valid YAML, or `embedding_model` is missing or empty | `model_config.yaml at <path> is unparsable: <reason>` |
| (iii) Unservable | The embedder responds with a different model than configured | `embedding model "<name>" is not servable: backend is serving "<other-name>"` |
| (iii) Unservable | The embedder responds with an error | `embedding model "<name>" is not servable: backend responded: <error>` |
| (iv) Dimension mismatch | Probed dimension differs from the required 1024 | `embedding model "<name>" produces dimension <N> but the embeddings table requires dimension 1024: a dimension-changing model requires rebuilding the vec0 embeddings table, which is currently unsupported — pick a model with dimension 1024 or plan a full rebuild` |

An unreachable backend (connection refused, 5xx or timeout), or an embedder
that cannot be resolved, gives no definitive model or dimension verdict.
A valid explicit `model_config.yaml` remains mandatory: serve accepts it and
can start degraded on a normal, first-run or cancelled-upgrade route. First-run
initialization uses that declared model; it invents no model or database
fallback. An upgrade or resume still requires a resolved embedder and stops
startup without one. If resolution and config validation both fail, the
original `resolve embedder for model_config probe: <error>` takes priority.
Faults (iii) and (iv) still refuse a definitive backend response.

With no resolved embedder, no Topic model reconciliation runs; Topic clean-up
and the expired-lease sweep still run. See
[Topic availability](upgrade-and-availability.md#topic-availability) for the
Topic rules and [Query modes while the query path is down](upgrade-and-availability.md#query-modes-while-the-query-path-is-down)
for message queries.

---

## 3. Supported ingest surfaces

`recall serve` ingests content through one surface: the **connector
instances** declared in `connectors.yaml`. The `jsonl` kind reads a file in
recall's JSONL format; the `slack` kind polls a Slack workspace's Web API with
the user token (`xoxp-`) of a recall-owned internal app
([The Slack connector](#3f-the-slack-connector)). `recall serve` runs every
enabled instance on the configured cycle. See
[`connectors.yaml` and the JSONL format](#3a-connectorsyaml-and-the-jsonl-format).

With no instance configured, `recall serve` starts and ingests nothing, and
`recall status` reports the ingest path `not_operational` with the reason
`no ingest source configured`.

The internal Go packages the eval suite uses to load a test corpus
(`internal/ingest/testingester`, `core.NewIngestSink` and a worker drain, as in
`test/eval/harness/state.go`) are not an operator surface: they require Go code
against unexported package APIs that may change without notice.

---

## 3a. `connectors.yaml` and the JSONL format

A connector instance is a named source that `recall serve` reads on a fixed
cycle. Two kinds exist: `jsonl`, one file in recall's JSONL format v1, which
any program can write, and `slack`, the
[Slack connector](#3f-the-slack-connector). The engineer-facing rules (how the file is read, what
each error stops) are in the
[ingester architecture](../architecture/ingester.md#1f-the-jsonl-connector);
this section is the operator how-to.

Configuring any instance makes the state directory a
[connector deployment](#a-connector-deployment-is-permanent) for good: from
then on every query and membership read
(`recall poster conversations`, `recall conversation members`) is scoped
to the declared caller by
[`visibility.yaml`](#3d-visibilityyaml), and only the admin caller (see
[Secrets file and admin](#3c-secrets-file-and-admin)) reads everything and
may annotate.

### Location

`connectors.yaml` sits at the root of the state directory, beside
`model_config.yaml`. With no file, no instance is configured. Under the
supervisor, the state directory is `serve.state_dir` in `supervisor.yaml`
(see [Supervised state directory](#supervised-state-directory)).

### Minimal example

Write a JSONL file (format below), then declare instance `work` over it. The
`path` must be absolute:

```yaml
instances:
  - name: work
    kind: jsonl
    path: /srv/recall-sources/work.jsonl
```

Restart serve so it reads the file (see [The restart rule](#the-restart-rule)),
for example under the supervisor:

```
recall supervise restart serve
```

Serve logs one line per started instance:

```
recall serve: connector instance "work" (jsonl) started: cycle interval 2m0s
```

`recall status --state-dir <serve.state_dir>` then shows the instance. The
ingest path reads
`not_operational` until the instance's first successful cycle, which runs as
serve starts. Then:

```
PATH    STATE        REASON
query   operational  -
ingest  operational  -
mode: enforced
admin secret: absent
CONNECTOR  STATE  LINE  LAST_SUCCESSFUL_CYCLE
work       ok     -     2026-10-05T20:25:00Z
```

`mode: enforced` means the state directory is a
[connector deployment](#a-connector-deployment-is-permanent).
`admin secret: absent` means no admin secret is written yet (see
[Secrets file states](#secrets-file-states)). Every status
field is described under
[`recall status`](../reference/status.md#connector-deployment-status) in the
surface reference.

### Cycle settings

Three optional top-level keys set every instance's cycle. Each is a Go
duration string, such as `90s`, `2m` or `1h30m`:

| Key | Default | Constraint |
|-----|---------|------------|
| `cycle_interval` | `2m` | At least `1s`, and less than the effective `membership_max_age` in `visibility.yaml` (`15m` when it is unset; see the [cross-file rule](../architecture/read-path-visibility.md#the-cross-file-rule)). Measured from the start of one cycle to the start of the next; a cycle that runs longer than the interval is followed at once by the next. |
| `backfill_budget` | Half the effective `cycle_interval` | Positive, and less than `cycle_interval`. |
| `poster_refresh_period` | `30m` | Positive. |

```yaml
cycle_interval: 1m
backfill_budget: 20s
poster_refresh_period: 30m
instances:
  - name: work
    kind: jsonl
    path: /srv/recall-sources/work.jsonl
```

Status reports the ingest path not operational when an enabled instance has
had no successful cycle within 5 minutes, so with a `cycle_interval` of 5
minutes or more, a healthy instance reads not operational between cycles.

### Instances

Each entry under `instances` takes:

| Key | Required | Notes |
|-----|----------|-------|
| `name` | Yes | 1 to 32 characters from lowercase `a`–`z`, `0`–`9`, `-` and `_`. Unique in the file. `slack` is reserved and refused. |
| `kind` | Yes | `jsonl` or `slack`. Any other kind is refused. |
| `enabled` | No | `true` or `false`. Default `true`. A disabled instance is not run and not shown in status, but it is still configured. |
| `path` | Yes, for `jsonl` | Absolute path of the JSONL file. A path that does not exist is accepted: the instance reports `source_unavailable` until the file appears. |
| `channels` | No, `slack` only | The channel allowlist: a list of Slack channel IDs, such as `C0EXAMPLE01`. The instance reads exactly these channels and discovers no other. An ID may not contain `:`; a repeated ID counts once. Absent, `[]` or no value reads no channel; the owner's DMs with bots on `dm_bots_add` can still be read. |
| `dm_include` | No, `slack` only | `true` or `false`. Default `true`. Whether the token owner's 1:1 DMs with qualifying bots are read at all ([DMs with bots](#dms-with-bots)). With `false`, no DM is read and the two lists below have no effect. |
| `dm_bots_add` | No, `slack` only | A list of Slack user IDs, such as `U0EXAMPLE01`: bots whose DM with the token owner qualifies even when they are in no allowlisted channel. A repeated ID counts once. |
| `dm_bots_only` | No, `slack` only | A list of Slack user IDs, as `dm_bots_add`. When present, only these bots' DMs can be read; `[]` is present and admits no bot. Absent means no such limit. |
| `token_key` | Yes, for `slack` | The secrets-file key that holds the instance's user token ([Step 2](#step-2-install-the-app-and-store-the-token)). A key name, never the token: an ASCII letter or `_` followed by letters, digits and `_`, and never `admin_secret`. |
| `thread_horizon` | No, `slack` only | Go duration. Default `720h` (30 days). Thread replies are tracked only for parents newer than it ([Thread replies](#thread-replies-the-horizon-and-d)). |
| `thread_reread_window` | No, `slack` only | Go duration, D. Default equal to the effective `thread_horizon`. Each cycle re-reads the newest D for new thread replies; with D shorter than the horizon, the rest of the horizon is re-read once per `rescan_period`. Never longer than `thread_horizon` ([How D is set](#how-d-is-set)). |
| `rescan_window` | No, `slack` only | Go duration. Default `168h` (7 days). How far back the trailing rescan re-reads messages and thread replies for edits and deletes ([Freshness: the trailing rescan](#freshness-the-trailing-rescan)). |
| `rescan_period` | No, `slack` only | Go duration. Default `15m`. How often each conversation is rescanned. |

Any other key, at the top level or in an entry, is refused, and so is a key
of one kind in an entry of the other, such as `rescan_window` on a `jsonl`
instance (`unknown_key`).

A `slack` instance `work` reading one channel, with the thread and rescan
defaults written out (the DM keys are left out, so the owner's DMs with that
channel's bots are also read):

```yaml
instances:
  - name: work
    kind: slack
    channels:
      - C0EXAMPLE01
    token_key: slack_work_token
    thread_horizon: 720h
    thread_reread_window: 720h
    rescan_window: 168h
    rescan_period: 15m
```

`thread_horizon`, `thread_reread_window`, `rescan_window` and `rescan_period`
can be left out to take these defaults. Each must be a positive Go duration:
a value that does not parse is refused (`malformed_duration`), as is zero or
a negative value (`non_positive_duration`), a key written with no value
(`empty_value`) and a list or map (`wrong_type`). `rescan_window` and
`rescan_period` are not bounded by any other key. A `thread_reread_window`
longer than `thread_horizon` is refused
(`reread_window_over_horizon`), as is a `token_key` that is not a valid key
name (`malformed_token_key`) or names the admin secret's key
(`token_key_is_admin_key`), a `channels` entry that is not a valid ID
(`malformed_channel_id`), a `dm_bots_add` or `dm_bots_only` entry
that is not a valid user ID (`malformed_user_id`), and a `dm_include`,
`dm_bots_add` or `dm_bots_only` key written with no value
(`empty_value`). The DM keys are left out above, so they take their
defaults (`dm_include: true`, no lists); [DMs with bots](#dms-with-bots) shows them in use. The app and
the token come first: [The Slack connector](#3f-the-slack-connector).

### Instance names are permanent

Once an instance has ingested anything, its name is permanent: the stored
items, posters and memberships carry it. To retire an instance, set
`enabled: false` and keep the entry:

```yaml
instances:
  - name: work
    kind: jsonl
    enabled: false
    path: /srv/recall-sources/work.jsonl
```

Removing or renaming the entry of an instance that holds data, or deleting
`connectors.yaml` while any instance holds data, makes the configuration
invalid.

### Invalid or missing file

An invalid `connectors.yaml`, or a missing one while the database holds
instance data, is a config problem:

- `recall serve` refuses to start. It prints one line on stderr and exits 1,
  before it writes anything:

  ```
  recall: connectors config "<state-dir>/connectors.yaml" invalid: reserved instance name (key instances[0].name, line 2)
  ```

  The line names the file, the kind of problem and, where they apply, the key
  and the line. Under the supervisor, serve is relaunched under the restart
  backoff until the file is fixed.
- `recall query`, `recall poster conversations` and
  `recall conversation members` fail with the same text after `recall: `,
  for every caller, admin included. `recall annotate` fails with it for
  admin and with `admin caller required` for every other caller.
- `recall status` keeps working, exits 0 and reports the problem with
  `mode: undetermined`; as admin it still shows every conversation.
- `recall poster list`, `recall poster get` and `recall poster lookup` keep
  working.

No value from the file is ever echoed. A name-permanence problem names the
instance that holds data and says what to do instead:

```
recall: connectors config "<state-dir>/connectors.yaml" invalid: no entry for an instance that holds instance data (instance "work"); set enabled: false on the instance instead of removing or renaming it
recall: connectors config "<state-dir>/connectors.yaml" invalid: file missing while the database holds instance data (instance "work"); restore the file, and set enabled: false on an instance instead of removing it
```

The surface reference lists the
[problem codes and status fields](../reference/status.md#connector-deployment-status).

### A connector deployment is permanent

The first time `recall serve`, `recall query`, `recall annotate`,
`recall status`, `recall poster conversations` or
`recall conversation members` reads a valid `connectors.yaml` that declares
an instance,
enabled or not, it durably marks the state directory as
a connector deployment. The mark is never cleared (the
[read-path visibility architecture](../architecture/read-path-visibility.md#2a-deployment-modes-the-latch-and-the-refusal-order)
covers the mark and the refusal order). In a connector deployment:

- every message read (`recall query` in every mode, `recall_query`) runs
  for the declared caller under [`visibility.yaml`](#3d-visibilityyaml):
  admin (see [Admin through the CLI](#admin-through-the-cli)) sees
  everything, an accepted bot sees only the conversations it is a member
  of, a caller that declares nothing is refused with
  `caller identity missing`, and any other declaration with
  `caller not recognized`. With `enforce: false` (disabled mode) every
  caller sees everything;
- annotate (`recall annotate`, `recall_annotate`) runs only as admin, with
  enforcement on or off: bots are read-only on messages, and every other
  caller gets `admin caller required`;
- the membership reads (`recall poster conversations`,
  `recall conversation members` and their MCP tools) answer by the same
  rules, within the conversations the caller can see;
- `recall status` and `recall_status` keep working and report the mode and
  the admin secret's state, and show each caller only the conversations it
  can see (admin: every conversation, with its lag), plus a
  [Topic block](../reference/status-callers.md#topic-block): an accepted bot's own
  Topic figures, admin's totals;
- the poster reads (`recall poster list|get|lookup`,
  `recall_poster_list|get|lookup`) keep working and return the same records
  to every caller, whatever it declares (see
  [Privacy and limits](#3b-privacy-and-limits));
- the Topic commands (`recall topic usage`, `recall topic add`,
  `recall topic remove`, `recall topic delete`, `recall topic get`,
  `recall topic search`, `recall topic list`, `recall topic alias-add`,
  `recall topic alias-remove`, `recall topic merge`, `recall topic owners` and their
  `recall_topic_*` tools) identify
  the caller as an owner or admin in enforced and disabled mode and without
  `visibility.yaml` alike, and any other caller gets
  `accepted caller identity required`. They resolve the deployment
  read-only and never set the mark: a Topic call alone does not make a state
  directory a connector deployment.

Removing `connectors.yaml` never returns the directory to open mode. With
instance data in the database, a missing file is the config problem above;
without it, reads stay gated exactly as above. Removing `visibility.yaml`
never opens anything either (see
[Invalid or deleted file](#invalid-or-deleted-file)). The refusal order and
texts are in
[Connector deployments](../reference/connector-deployments.md).

### The restart rule

An edit to `connectors.yaml` or `visibility.yaml`, or the deletion of
either, reaches `recall serve` only after serve is restarted; one-shot CLI
commands apply it on their next invocation. Serve reads both files once, at
start, and nothing watches them. Under the supervisor, restart serve with
`recall supervise restart serve`.

### JSONL format v1

The file is UTF-8 JSON Lines: one JSON object per line, LF or CRLF line
endings. Blank lines are skipped but counted, so a line number is always the
physical line. There are no comments.

**Header.** The first non-blank line is the header, with exactly these three
fields:

```json
{"kind":"header","format":"recall-jsonl","version":1}
```

**Records.** Every later line is one record. Its `kind` is one of:

| `kind` | Required fields | Optional fields |
|--------|-----------------|-----------------|
| `poster` | `id` | `name`, `is_bot`, `gone` |
| `conversation` | `id`, `members` | `name`; `conversation_kind`, required on the conversation's first record |
| `message` | `conversation`, `id`, `author`, `ts`, `text` | `thread_root`, `mentions`, `author_name` |
| `edit` | `conversation`, `id`, `text` | — |
| `delete` | `conversation`, `id` | — |

- `conversation_kind` is `public_channel`, `private_channel`, `dm` or
  `group_dm`.
- `ts` is an RFC 3339 timestamp.
- A `poster` `id`, `author`, and the entries of `members` and `mentions` are
  native poster IDs, without the instance prefix: write `U0EXAMPLE01`, and
  recall adds `work:` to make the poster ID `work:U0EXAMPLE01`. A value
  already written as `work:U0EXAMPLE01` is stored as `work:work:U0EXAMPLE01`.
- `thread_root` is the `id` of the message a reply belongs to.
- A `message`, `edit` or `delete` names a conversation an earlier
  `conversation` record declared.
- IDs are non-empty, with no whitespace, control or invisible format
  characters. A field a kind does not list is refused.

```json
{"kind":"header","format":"recall-jsonl","version":1}
{"kind":"poster","id":"U0EXAMPLE01","name":"Example Poster"}
{"kind":"conversation","id":"C0EXAMPLE01","name":"example-channel","conversation_kind":"public_channel","members":["U0EXAMPLE01"]}
{"kind":"message","conversation":"C0EXAMPLE01","id":"M0EXAMPLE01","author":"U0EXAMPLE01","ts":"2026-10-05T12:00:00Z","text":"hello from the example channel"}
```

**Restated state.** `poster` and `conversation` records restate the present.
A later `poster` record changes only the fields it carries. A later
`conversation` record's `members` is the full current member set, replacing
the previous one: list everyone, every time.

**Append to update.** Add new records to the end of the file: new messages,
`edit` records carrying a message's new text, `delete` records, and restated
posters and conversations. Write each record as a complete line ending in a
newline; a final line without its newline is read once it holds a complete
JSON object. Each cycle reads what was appended since the last one.

**The `:` rule.** Conversation IDs and message IDs never contain `:` (the
`id` of a `conversation`, `message`, `edit` or `delete`, the `conversation`
field, and `thread_root`). A stored item's external ID is
`<conversation-id>:<message-id>`, so a `:` in either part could make two
different messages share one external ID. (This is not the numeric item ID
`recall annotate` takes.) Poster native IDs (a `poster` `id`, `author`,
`members`, `mentions`) may contain `:`.

**When status shows `malformed_source`.** Status shows the instance's state
as `malformed_source` and the 1-based line of the bad record in the `LINE`
column (`line` in JSON):

```
CONNECTOR  STATE             LINE  LAST_SUCCESSFUL_CYCLE
work       malformed_source  8     2026-10-05T20:25:01Z
```

Everything before that line was ingested; nothing at or after it is, and every
cycle stops there until it is fixed. Open the file at that line, check the
record against the rules above, and correct it in place. The next cycle
resumes from that line, and the state returns to `ok` once it succeeds.
Nothing is ingested twice. After 5 minutes without a successful cycle the
ingest path also reads not operational.

---

## 3b. Privacy and limits

What recall protects and what it can know, for an operator deciding what to
ingest.

### Poster records are not private

Poster existence, poster IDs, names, name history and the bot and gone flags
are not private: visibility protects only message content and conversation
membership, and Topics are private to their owner. Topics are readable,
modifiable and deletable by admin. Anyone who can reach recall, through the
CLI on this host or through the MCP surface, can enumerate every poster of
every connector instance, read each poster's name history and find posters by
any name they have been seen under, with `recall poster list`, `recall poster get` and
`recall poster lookup` (or `recall_poster_list`, `recall_poster_get` and
`recall_poster_lookup`). Every caller gets the same poster records, whatever
it declares: a caller with no declaration, one refused for message reads, and
admin alike. A declaration (`--principal`, `--principal-env` or the
`X-Recall-Principal` header) given to a poster read is accepted and ignored,
never refused. Which conversations a poster is in is membership, which is
protected: `recall poster conversations` and `recall conversation members`
answer only within the caller's visible conversations. Before ingesting a
source, decide whether
its posters' names and name changes may be visible to every caller. The
operations are described in the
[surface reference](../reference/posters.md).

### What recall knows about names

- **recall knows a past name only if it observed that name while it was in
  use.** recall records a poster's name when a connector cycle reports it or
  when it ingests a message the poster wrote under it. A name the poster took
  and dropped between two observations is never recorded, so the name history
  can have gaps.
- **Name times are recall's observation times, not the source's.** A name's
  first-seen time is when recall first saw it, not when the poster adopted it,
  and its last-seen time is when recall last saw it. A long interval between
  cycles, or a source backfilled long after the fact, makes these times later
  than the changes they record.
- **Query hits show the author name recorded at ingest.** recall records each
  message's author name when it ingests the message, and hits show that name
  beside the poster's current name. For a backfilled message it is the
  author's name at backfill time, not the name in use when the message was
  posted, so backfilling a source after a rename shows the new name on its
  old messages.

### Paged name lookups can skip or repeat a poster

`recall poster lookup` and `recall_poster_lookup` rank posters by the names
recorded when each page is served. If a connector cycle or an ingested message
records a new or changed name for a poster while a caller is paging through a
lookup with its cursor, the remaining pages may leave that poster out or list
it again. Lookups over names that do not change while they are paged are
complete, with no poster listed twice. Callers that need a consistent answer
after names may have changed start the lookup again without the cursor. The
[surface reference](../reference/posters.md#poster-lookup-results) describes
the lookup results.

### Replies to old threads are not tracked

For a [Slack connector](#3f-the-slack-connector) instance, replies to threads
older than the thread-reply horizon (`thread_horizon`, 30 days by default)
are not tracked. The backfill fetches every thread's replies once, whatever
the thread's age. After that, a new reply to a thread older than the horizon
reaches recall only if it is also sent to the channel. Status shows the
horizon for each instance
([Thread replies: the horizon and D](#thread-replies-the-horizon-and-d)).

### Edits and deletes older than the rescan window

For a [Slack connector](#3f-the-slack-connector) instance, edits and deletes
of messages older than the rescan window are never picked up. A trailing
rescan re-reads each conversation's last `rescan_window` (7 days by default)
once per `rescan_period` (15 minutes by default), so an edit or delete inside
the window shows within the rescan period plus one `cycle_interval`, about
17 minutes at the defaults
([Freshness: the trailing rescan](#freshness-the-trailing-rescan)).

### Replies to threads older than D

D (`thread_reread_window`) is the per-cycle thread re-read window: each cycle
picks up new replies in threads whose parent lies inside the newest D. D is
never longer than the horizon and equals it by default. Under the
[older band fallback](../architecture/ingester.md#older-band-fallback), D
is shorter than the horizon, and a reply to a thread older than D
is findable within the rescan period plus one cycle, about 17 minutes at the
defaults. Every thread inside the horizon is still followed
([How D is set](#how-d-is-set)).

### Visibility is not a defence against a hostile bot

[Visibility](#3d-visibilityyaml) prevents inadvertent cross-bot visibility:
a bot that declares its own poster ID sees only the conversations it is a
member of, so one bot's sessions do not stumble on another's conversations.
It is not a defence against a hostile bot. recall trusts the declaration it
is given, so a process that can choose its own declaration, or read the
operator's config, can claim another poster's identity, read what that
poster sees, and read, write and delete that poster's Topics. Keep each bot's
entry in a scope only that bot loads (see
[Bot onboarding](#3e-bot-onboarding)), and give recall's MCP surface only to
programs you would trust with that access.

---

## 3c. Secrets file and admin

recall keeps every secret value in one file of its own, the secrets file.
It holds the admin secret: the value that lets the operator
read every message, annotate and see every conversation in status in a
[connector deployment](#a-connector-deployment-is-permanent), where every other
caller sees only what [`visibility.yaml`](#3d-visibilityyaml) allows it and
cannot annotate. It
also holds each [Slack connector](#3f-the-slack-connector) instance's user
token, under the key the instance's `token_key` names.
Writing the file is an
[operator-only step](#writing-the-secrets-file). The engineering rules behind
it are in
[engineering best practices — Secrets](../architecture/engineering-best-practices.md#secrets).

Never provision a recall secret through a platform or pod-wide secrets store
that injects values into process environments: that puts the value in the
environment of every program, shell and agent on the host. The secrets file
is the only place a recall secret lives.

### Secrets file location

- `$XDG_CONFIG_HOME/recall/secrets.env`
- `~/.config/recall/secrets.env` when `XDG_CONFIG_HOME` is unset or empty

`RECALL_SECRETS_FILE`, when set and non-empty, names another path instead. It
names a path, never a secret. Prefer the default location: supervised serve
sees `RECALL_SECRETS_FILE` only when it is set in the environment the
[start command](#start-command-environment) runs in, and the autostart entry
runs the start command with the desktop session's environment, not your
shell's. With the variable set in your shell only, the CLI reads one file and
supervised serve another, and `recall status` reports a different admin
secret state from `recall_status`. If you do use it, set it identically
wherever the start command, the autostart entry and your CLI commands run.

The file must be:

- outside every repository and git work tree (if your config directory is
  itself in a git work tree, use `RECALL_SECRETS_FILE` for a path outside it),
  and outside the state directory;
- a regular file, not a symlink;
- owned by the user that runs recall;
- mode 0600 (no group or other permission bit).

A file that breaks any of these is not loaded at all
([`rejected`](#secrets-file-states)).

### Secrets file format

One entry per line, `KEY=value`. Blank lines and lines starting with `#` are
ignored. Spaces and tabs around the key and the value are trimmed; the value
is otherwise taken verbatim (quotes are part of it, and a `#` after the `=` is
not a comment). A key is an ASCII letter or `_` followed by letters, digits
and `_`, and may appear only once. The admin secret's key is `admin_secret`;
a Slack token's key is the one its instance's `token_key` names.
Well-formed keys recall does not use are ignored, so a mistyped key reads as
no admin secret, or as a missing token (the instance shows `auth`).

### Writing the file

**Operator-only.** Create the file empty with mode 0600, then append the
admin secret, generated as 32 random bytes in URL-safe base64 without
padding. Run these in bash, as the user that runs recall:

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
mkdir -p "$(dirname "$f")"
( umask 077 && : >> "$f" )
chmod 600 "$f"
printf 'admin_secret=%s\n' "$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=')" >> "$f"
```

The value goes from `openssl` straight into the file. It is never displayed,
and it never appears on a command line (`printf` is a bash builtin) or in
your shell history, which records only the command text. Run the last line
once: a second `admin_secret` line makes the file `rejected`. To replace the
secret, see
[Rotating or removing the admin secret](#rotating-or-removing-the-admin-secret).

Do not use plain `openssl rand -base64 32` output: its `+`, `/` and `=`
characters make the secret `insecure`, and admin stays disabled. The strength
rule: at least 43 characters, every one from the URL-safe base64 alphabet
(`A`-`Z`, `a`-`z`, `0`-`9`, `-`, `_`), and not shaped like a poster ID (no
`<instance>:<native-id>` form), so it can never equal a caller's poster ID.
The command above always meets it.

Check the file without reading it, and confirm the state. The state line
appears only in a connector deployment:

```
ls -l "$f"
recall status --state-dir <serve.state_dir>
```

`ls -l` shows `-rw-------` and your user; status shows
`admin secret: present`. Then restart serve so it reads the file (see
[When a change takes effect](#when-a-change-takes-effect)):

```
recall supervise restart serve
```

### Who reads it

- `recall serve`, at start, in a connector deployment, and again each time a
  Slack connector instance authenticates (to read its `token_key`).
- `recall query`, `recall annotate`, `recall status`,
  `recall poster conversations`, `recall conversation members` and every
  `recall topic` command, on every invocation, in a connector deployment or
  under a [config problem](#invalid-or-missing-file).
- `recall secrets check-exposure`, the one documented exception, in any
  deployment (see [Secrets-exposure check](#secrets-exposure-check)).

Nothing reads it in open mode. `recall poster list`, `recall poster get`,
`recall poster lookup`, `recall mcp-stdio` and `recall supervise` never read
it, and the supervisor never opens it: it passes only `XDG_CONFIG_HOME` and
`RECALL_SECRETS_FILE` to serve, so serve finds the same file (see
[Child environments](#child-environments)).

### Secrets file states

`recall status` reports the admin secret's state as `admin secret: <state>`
(`admin_secret.state` in JSON), never the value. `recall status` shows the
file as the CLI reads it now; `recall_status` shows what serve read at its
start.

| State | Meaning | Fix |
|-------|---------|-----|
| `absent` | No file, no `admin_secret` key, or an empty value. Admin is disabled. | [Write the file](#writing-the-file). If you expected `present`, check the path (`RECALL_SECRETS_FILE`) and the key's spelling. |
| `rejected` | The file failed a check below and none of it is used. Admin is disabled. | Fix the named problem. |
| `insecure` | The admin secret fails the strength rule. Admin is disabled. | Replace it with a generated one ([Rotating](#rotating-or-removing-the-admin-secret)). |
| `present` | The admin secret passes. Admin is enabled. | — |

`rejected` and `insecure` are not errors: the command keeps running with
admin disabled and writes one line to stderr, which names the file and the
problem and never a value or its length. serve writes the same line, with the
prefix `recall serve:`, to its log (`serve.log` under the supervisor). A
rejected file:

```
recall: secrets file "<path>" not loaded: <problem>
recall: secrets file "<path>" not loaded: line <n>: <problem>
```

| `<problem>` | Fix |
|-------------|-----|
| `not a regular file (a symlink, directory or other special file is never loaded)` | Replace it with a regular file at that path. |
| `not owned by the user running recall` | Recreate it as the user that runs recall. |
| `group or other permission bits are set (run chmod 600 on it)` | `chmod 600` on it. |
| `it lies inside the state directory (move it outside)` | Move it; use the default location. |
| `it lies inside a git work tree (move it outside every repository)` | Move it outside every repository. |
| `it cannot be read` | Make it readable by its owner. |
| `the line is not blank, a comment or KEY=value with a valid key` (with `line <n>`) | Fix that line without printing the file; it is usually a stray or wrapped line. Rewriting the file as in [Writing the file](#writing-the-file) also fixes it. |
| `the line repeats a key of an earlier line` (with `line <n>`) | Keep one line per key. |

An insecure secret:

```
recall: admin is disabled: the admin secret in the secrets file is insecure; it must be at least 43 characters, all from the URL-safe base64 alphabet (A-Z, a-z, 0-9, '-', '_')
```

Re-check the file's permissions after every reboot. After fixing a rejection
or replacing an insecure secret, [restart serve](#when-a-change-takes-effect).

### When a change takes effect

serve reads the admin secret once, at start. A new, rotated or removed admin
secret, and a fixed mode or owner, reach MCP (`recall_query`,
`recall_annotate`, `recall_status`) only after serve restarts:

```
recall supervise restart serve
```

The one-shot CLI commands read the file on their next invocation. This is the
same rule as for [`connectors.yaml`](#the-restart-rule). Revoking a leaked
admin secret therefore takes both steps: rotate it, then restart serve; until
the restart, MCP still accepts the old value.

A Slack connector instance's token is read when the instance authenticates:
at its first cycle, and again after Slack refuses the token it holds. A fixed
token is therefore picked up without a restart once the old one is refused; to
switch from a token Slack still accepts, restart serve.

### Rotating or removing the admin secret

**Operator-only.** Write a new file beside the old one with every other line
kept and a fresh admin secret, then move it into place:

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
rm -f "$f.new"
( umask 077
  { grep -v -E '^[[:space:]]*admin_secret[[:space:]]*=' "$f" || true
    printf 'admin_secret=%s\n' "$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=')"
  } > "$f.new" ) && mv "$f.new" "$f"
recall supervise restart serve
```

To remove the admin secret, run the same commands without the `printf` line.
Nothing is printed: `grep`'s output goes only to the new file. The first line
removes any leftover `secrets.env.new`, because `umask` applies only when a
file is created and a leftover keeps its old mode. Then confirm
the state with `recall status` as above.

### Admin through the CLI

The operator acts as admin from the CLI by default. Load the secret into a
variable that exists only for one command, then name that variable with
`--principal-env`:

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
  recall query "release status" --principal-env ADMIN_CALLER --state-dir <serve.state_dir>
```

`ADMIN_CALLER` is any name you choose; recall has no built-in variable name.
The value never appears on a command line, on screen or in your shell
history, and the variable is set only in that one `recall` process. The same
form works for `recall annotate`, `recall status`,
`recall poster conversations`, `recall conversation members` and
every `recall topic` command. Admin names the bot whose Topics it acts on with
`--owner`, which every `recall topic` command takes except `owners`:

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
  recall topic usage --principal-env ADMIN_CALLER --owner work:U0EXAMPLE01 --state-dir <serve.state_dir>
```

Never give the admin secret with `--principal`: a command line is visible to
every process on the host (`ps`), and the secret would sit in that process's
arguments. Do not mistype the flag either: an unknown flag such as a
single-dash `-principal=<value>` is echoed in the error message and recorded
unredacted in [`invocation_log`](#the-invocation-log--evidence-contract). Do
not `export` the secret in a shell startup file, and never print it.

A wrong value is treated exactly like any unknown caller; nothing says
whether it resembled the admin secret. What it gets depends on the command:

- `recall query`, `recall poster conversations` and
  `recall conversation members` refuse it with `caller not recognized` in
  an enforced connector deployment with `visibility.yaml` present.
- `recall annotate` refuses it with `admin caller required`.
- `recall status` never refuses; it shows `caller: not_recognized`.
- `recall topic usage` refuses it with `accepted caller identity required`,
  in every deployment state.

If a correct value is refused, check that status shows
`admin secret: present`.

### Optional admin MCP entry

An MCP client can attach as admin through the stdio bridge, with the
variable's name, never its value, in the entry:

```json
{
  "mcpServers": {
    "recall-admin": {
      "command": "recall",
      "args": ["mcp-stdio", "--mcp-port", "7318", "--principal-env", "ADMIN_CALLER"]
    }
  }
}
```

The client must launch the bridge with `ADMIN_CALLER` set, so the secret is
in that agent's environment, readable by every tool and shell the agent runs,
and every call it makes sees everything. Set one up only by hand, as the
operator, for a session you would trust with your own access, and rotate the
secret if that environment may have leaked. Agents never set up an admin
entry, and no MCP config ever contains the secret.

### Secrets-exposure check

**Operator-only.** `recall secrets check-exposure` searches recall's own logs,
its `query_log`, `query_results`, `topic_query_log` and `invocation_log`
tables, status output on both surfaces (undeclared and as admin), and the
command line and environment of the respawn loop, the supervisor and each
child for every non-empty value in the secrets file, and prints only a count
per location. It reads the
secrets file itself, which makes it the one documented exception to the
[reader list](#who-reads-it). The full matching, location and output contract
is in the
[surface reference](../reference/operator-commands.md#recall-secrets-check-exposure-cli-only-operator-only).

Run it with recall running under the supervisor, so every location can be
searched, with the same environment as your other recall commands:

```
recall secrets check-exposure
```

It prints one line per location, `<location>: <count>` or
`<location>: not searched (<reason>)`, and nothing else; it never prints a
value. It writes nothing (SQLite may create the database's empty `-wal` and
`-shm` files when serve is not running). Pass `--state-dir` only when the
state directory is not `serve.state_dir`.

- **Pass:** every location searched and every count `0`; exit 0.
- **A location `not searched`:** exit 1. The reason says what was missing,
  such as `admin is not enabled: the admin secret is absent or insecure` or
  `the recorded process is not running`. Fix it (start the supervisor, make
  the admin secret `present`) and run the check again.
- **A count above `0`:** exit 1. A secret is exposed in that location.
  Rotate it at once
  ([Rotating or removing the admin secret](#rotating-or-removing-the-admin-secret),
  including the serve restart), then find how it got there without printing
  the matching line: the location names where to look. Never read a log file
  to find it. Delete only rotated `<name>.log.<n>` files; empty the active
  `<name>.log` in place with `: > <file>` (the same copy-truncate the
  supervisor uses), never delete it: a running process keeps writing to a
  deleted log through its open file, so the file stays hidden and keeps
  growing. Run the check again after the rotation: it
  searches only the file's current values, so it confirms the new secret is
  not exposed.
- **The secrets file cannot be used:** one line on stderr ending
  `; nothing searched`, exit 1, nothing searched. Fix the file
  ([Secrets file states](#secrets-file-states)).

Record the counts in the rollout notes, never in the repo.
Agents never run the check against the live secrets file.

---

## 3d. `visibility.yaml`

In a [connector deployment](#a-connector-deployment-is-permanent),
`visibility.yaml` decides what each declared caller can read. Visibility
prevents inadvertent cross-bot visibility; it is not a defence against a
hostile bot (see
[Visibility is not a defence against a hostile bot](#visibility-is-not-a-defence-against-a-hostile-bot)).
The engineering rules behind it are in the
[read-path visibility architecture](../architecture/read-path-visibility.md#visibilityyaml).

### What a declared bot sees

A declared bot sees only the conversations its poster is currently a member
of, plus its grants, minus its denies. Membership comes from the source: each
connector cycle reports who is in each conversation, and a join or a leave
applies on the next query. A conversation whose membership is stale (not
refreshed within `membership_max_age`) or was never reported, items with no
conversation, and items that belong to no connector conversation (such as
items with source `slack` that an older database may still hold) are
admin-only.
Admin sees everything. Renaming a poster or a conversation never changes
what anyone sees.

### Location

`visibility.yaml` sits at the root of the state directory, beside
`connectors.yaml`. Under the supervisor, the state directory is
`serve.state_dir` in `supervisor.yaml`, or recall's default state directory
when that key is unset. Install writes an empty one before
any connector exists, and never recreates a missing one afterwards (see
[Empty `visibility.yaml`](#empty-visibilityyaml)).

### Keys and defaults

Every key is optional. An empty file is valid and means every default:
enforced, with no grants, denies or human callers, and a `15m`
`membership_max_age`.

| Key | Value | Default |
|-----|-------|---------|
| `enforce` | `true` or `false`. `false` is [disabled mode](#disabled-mode). | `true` |
| `grants` | Poster ID → list of conversation references the poster may also see. | None |
| `denies` | Poster ID → list of conversation references the poster never sees. | None |
| `human_callers` | List of poster IDs of humans accepted as callers. | None |
| `membership_max_age` | Go duration string, positive. A membership report older than this is stale. | `15m` |

A poster ID is `<instance>:<native-id>`, such as `work:U0EXAMPLE01`; a
conversation reference is `<instance>:<conversation-id>`, such as
`work:C0EXAMPLE01`. Any other key is refused.

```yaml
membership_max_age: 15m
human_callers:
  - work:U0EXAMPLE03
grants:
  work:U0EXAMPLE01:
    - work:C0EXAMPLE02
denies:
  work:U0EXAMPLE01:
    - work:C0EXAMPLE03
```

Here bot `work:U0EXAMPLE01` sees the conversations it is a member of, plus
`work:C0EXAMPLE02` whether or not it is a member, and never
`work:C0EXAMPLE03`. The human poster `work:U0EXAMPLE03` may declare itself
as a caller and sees the conversations it is a member of.

### Human callers, grants and denies

- **`human_callers`.** Only bots are accepted as callers by default. List a
  human's poster ID here when that person queries recall under their own
  identity. A caller that is neither a bot nor listed is refused with
  `caller not recognized`.
- **`grants`.** Give a bot a conversation it is not a member of, for example
  a channel whose content it needs but which it should not join. A grant
  applies however old the conversation's membership report is.
- **`denies`.** Hide a conversation from a bot that is a member of it. A
  deny wins over both membership and a grant.

A grant never makes a poster a caller: an unknown, gone or refused poster
stays refused whatever it is granted, and a grant never reaches items that
belong to no conversation.

A declared poster is accepted only when its ID is well formed, its instance
is configured in `connectors.yaml`, recall has a record of it (the connector
has reported it), it is not gone, and it is a bot or is listed in
`human_callers`. [Bot onboarding](#3e-bot-onboarding) shows how to find a
bot's poster ID.

### `membership_max_age` and the cross-file rule

A conversation's membership counts only while its last successful
membership report is no older than `membership_max_age`. Each connector
cycle refreshes it, so `cycle_interval` in `connectors.yaml` must be less
than `membership_max_age` (`2m` and `15m` by default). The rule holds in
every mode, open mode included. A pair that breaks it is a config problem
with the effects of an [invalid file](#invalid-or-deleted-file); the line
names both files and both keys, and never a value:

```
recall: connectors config "<state-dir>/connectors.yaml" and visibility config "<state-dir>/visibility.yaml" invalid together: cycle_interval not less than membership_max_age (connectors.yaml key cycle_interval; visibility.yaml key membership_max_age, line 1)
```

When an instance stops reporting (its source is down or its cycles fail),
its conversations become admin-only once their last report is older than
`membership_max_age`, and visible again after the next successful cycle.

### Disabled mode

`enforce: false` turns enforcement off in a connector deployment: every
caller sees everything, declared or not, exactly as admin does.
`recall annotate` still runs only as admin. The operator is warned every
time with one fixed line on stderr:

- at every `recall serve` start (in `serve.log` under the supervisor), with
  the prefix `recall serve:`;
- on every `recall query`, `recall poster list|get|lookup`,
  `recall poster conversations` and `recall conversation members`, with the
  prefix `recall:`.

```
recall: visibility enforcement is disabled (enforce: false in visibility.yaml): every caller sees everything
```

`recall annotate` and `recall status` write no warning line; status carries
the warning in its output instead. Confirm the mode with `recall status`:

```
recall status --state-dir <serve.state_dir>
```

```
mode: disabled
mode warning: visibility enforcement is disabled (enforce: false in visibility.yaml): every caller sees everything
admin secret: present
```

`recall_status` shows the same (`mode` and `mode_warnings` in JSON). To
turn enforcement back on, remove `enforce: false` (or set it to `true`),
restart serve, and check that status shows `mode: enforced` with no
`mode warning:` line. In open mode `enforce: false` changes nothing.

### Invalid or deleted file

An invalid `visibility.yaml` (an unknown key, a malformed poster ID or
conversation reference, a malformed or non-positive duration, or a value of
the wrong shape) is a config problem, exactly like an
[invalid `connectors.yaml`](#invalid-or-missing-file):

- `recall serve` refuses to start, prints one line on stderr and exits 1:

  ```
  recall: visibility config "<state-dir>/visibility.yaml" invalid: malformed poster ID (key grants, line 2)
  ```

- `recall query` and the membership reads fail with the same text, for
  every caller, admin included; `recall annotate` fails with it for admin
  and with `admin caller required` for every other caller. An invalid file
  that says `enforce: false` is never disabled mode.
- `recall status` and the poster reads keep working; status shows
  `mode: undetermined` and the problem as a `config problem:` line.

The line names the file, the kind of problem, and the schema key and line;
it never echoes a value from the file. Fix the file, then restart serve.

Deleting `visibility.yaml` never widens access. In a connector deployment
without the file, every non-admin message read and membership read
is refused with `visibility config missing`; admin and the poster reads keep
working, and status shows:

```
mode: enforced
config problem: visibility config missing
```

A running serve keeps the file it read at start until it restarts; the CLI
applies the deletion at once. Install never recreates the file in a
connector deployment. Restore it (or write the content your deployment
needs). For a new install, an empty file selects the [defaults](#keys-and-defaults).
Then run `recall supervise restart serve`.

### Applying a change

The [restart rule](#the-restart-rule) applies: serve reads
`visibility.yaml` once, at start, so restart serve after every edit
(`recall supervise restart serve`); one-shot CLI commands apply it on their
next invocation. Memberships, unlike the file, apply on the next query.

---

## 3e. Bot onboarding

Each bot that reads recall over MCP gets its own recall MCP entry, which
declares the bot's poster ID to recall. The bot's host takes no other part:
recall never reads another program's config, and nothing here depends on
which program runs the bot. The steps use instance `work` and the bot
poster ID `work:U0EXAMPLE01`.

### Step 1: find the bot's poster ID

List the bot posters recall knows:

```
recall poster list --bot --source work --include-gone=false
```

```
ID                CURRENT NAME  BOT   GONE
work:U0EXAMPLE01  Example Bot   true  false

--- (no more results)
```

Take the poster ID from this list only, never from a name or from another
program's files. The operator approves each pairing of a bot with its
poster ID before any entry is written (an
[operator-only step](#approving-a-per-bot-mcp-entry)). A bot that is not in
the list yet has not been reported by a connector cycle; it cannot be
declared until it is.

### Step 2: the entry

The entry launches the stdio bridge, `recall mcp-stdio`, with the bot's
declaration. Use one of two forms:

- **Literal**, `--principal <instance>:<native-id>`:

  ```json
  {
    "mcpServers": {
      "recall": {
        "command": "recall",
        "args": ["mcp-stdio", "--mcp-port", "7318", "--principal", "work:U0EXAMPLE01"]
      }
    }
  }
  ```

- **By variable**, `--principal-env <variable>`, where the program that
  starts the bot's sessions sets the variable to the bot's poster ID:

  ```json
  {
    "mcpServers": {
      "recall": {
        "command": "recall",
        "args": ["mcp-stdio", "--mcp-port", "7318", "--principal-env", "CALLER_ID"]
      }
    }
  }
  ```

  `CALLER_ID` is any name you choose. recall defines no variable name and
  never takes a caller from the environment unless `--principal-env` names
  the variable. An unset or empty variable declares nothing.

The flag semantics are in the surface reference under
[Caller declaration](../reference/surfaces.md#caller-declaration) and
[`recall mcp-stdio`](../reference/mcp.md#recall-mcp-stdio).
`--mcp-port` must equal serve's port (to confirm it, see the
[MCP attach check](#mcp-attach-check)).

### Step 3: write the entry in a per-bot scope

- **One scope per bot.** Put each entry in a scope that only that bot's
  sessions load, never in a shared or user-wide scope that every bot
  loads. A shared entry with a literal `--principal` gives every bot the
  same identity, which is the cross-bot leak visibility exists to prevent.
  With the MCP client's scopes, only `--scope local` qualifies, and only
  when no other bot's sessions start in that directory. `--scope user` is
  user-wide, and `--scope project` writes a shared file into the bot's
  working directory (which may be another program's repo); neither
  qualifies.
- **No scope, no entry.** A bot for which no such scope exists gets no
  entry; tell the operator.
- **Back up first.** Copy the MCP client's config file that holds the
  scope, with its mode, before writing:
  `cp -p <client-config> <client-config>.bak`.
- **Config-only commands.** Write the entry with the MCP client's
  config-only commands, which start no session, for example
  `claude mcp add --scope local recall -- recall mcp-stdio --mcp-port 7318 --principal work:U0EXAMPLE01`
  run in the bot's own directory.
- **Read back.** Read back each entry's scope with config-only commands:
  `claude mcp get recall` in the bot's directory shows the entry and its
  scope, and `claude mcp get recall` in a neutral directory (one no bot
  uses) must show no entry, or one without a literal `--principal`, since
  only shared and user-wide entries appear there.
- **Single-server commands only in a bot's directory.** The only commands
  run in a bot's directory are the single-server commands for recall,
  `claude mcp add` and `claude mcp get recall`. Never run `claude mcp list`
  there: it starts every server it lists to check its health.

### Step 4: restart the bot

The operator restarts the bot so its sessions load the new entry (an
[operator-only step](#restarting-a-bot-after-its-entry-is-added)). After the
restart, run `claude mcp get recall` in the bot's directory again to confirm
the entry is still there: a live bot session also writes the MCP client's
config.

This is the only restart the entry needs. Serve restarts and reboots need no
bot restart or reconnect
([Bots across serve restarts and reboots](#bots-across-serve-restarts-and-reboots)).

### Step 5: verify from a neutral directory

Never open a session in a bot's working directory: it can displace the
bot's live session. Verify from a neutral directory, with
`--strict-mcp-config` so the session loads only the config you give it,
and a config that declares the bot's poster ID:

```
D=<absolute path of a new, empty directory>
mkdir "$D"
cat > "$D/recall-verify.json" <<'EOF'
{"mcpServers":{"recall":{"command":"recall","args":["mcp-stdio","--mcp-port","7318","--principal","work:U0EXAMPLE01"]}}}
EOF
(cd "$D" && claude -p "Call recall_query with text '<a token from one of the bot's conversations>' and intent 'onboarding check', then list the scope of every hit." \
   --strict-mcp-config --mcp-config "$D/recall-verify.json" \
   --allowedTools mcp__recall__recall_query < /dev/null)
rm "$D/recall-verify.json"
rmdir "$D"
```

The prompt comes right after `-p` and stdin is `/dev/null`, as in the
[MCP attach check](#mcp-attach-check), which gives the reasons.

A correct result shows hits only from conversations the bot is a member
of (plus its grants). Content known to exist only in a conversation the
bot is not in returns nothing. The same check with `--principal` removed
from the config shows the other side: `recall_query` returns
`caller identity missing`, while `recall_poster_list` still works (for this
variant, add `mcp__recall__recall_poster_list` to `--allowedTools`).

The CLI gives the same answer without a session:

```
recall query "<token>" --mode lexical --principal work:U0EXAMPLE01 --state-dir <serve.state_dir>
```

---

## 3f. The Slack connector

A `kind: slack` instance reads the channels on its allowlist from one Slack
workspace and, unless turned off, the token owner's 1:1 DMs with qualifying
bots ([DMs with bots](#dms-with-bots)). It polls the Slack Web API with a user token of a recall-owned
internal Slack app, and it only reads: it writes nothing back to Slack. The
engineer-facing rules are in the
[ingester architecture](../architecture/ingester.md#1k-the-slack-connector).

**The connector needs exactly one Slack credential: its app's user token
(`xoxp-`).** It needs no bot token (`xoxb-`) and no app-level token
(`xapp-`); do not create either, and set no Slack environment variable. The
connector app holds only the read scopes the connector needs, and its token
lives in recall's [secrets file](#3c-secrets-file-and-admin), never in an
environment variable.

### Step 1: create the app from the connector manifest

**Operator-only** ([Writing the secrets file](#writing-the-secrets-file)).
The app is defined by `slack-connector-app-manifest.yml` in the repo root.
It declares exactly these user scopes, all read-only:

- `channels:history`
- `groups:history`
- `channels:read`
- `groups:read`
- `users:read`
- `im:history`
- `im:read`

It has no bot user and no bot scope, no event subscriptions, no Socket
Mode, no distribution (it stays in the one workspace it is installed in)
and no app-level token. A test pins the scope list, so the file in the repo
is the app to create. The manifest's header comment says what each scope is
for.

Go to [api.slack.com/apps](https://api.slack.com/apps), click **Create New
App**, choose **From an app manifest**, pick the workspace, paste the
contents of `slack-connector-app-manifest.yml`, and create the app. Do not
add an app-level token or any scope, and do not turn on token rotation: a
rotating app issues `xoxe.xoxp-` tokens, which fail the connector's `xoxp-`
check (`auth`), and Slack does not let you turn rotation off again. The
manifest sets `token_rotation_enabled: false`.

### Step 2: install the app and store the token

**Operator-only** ([Writing the secrets file](#writing-the-secrets-file)).
In the app's settings, install it to the workspace as the user whose access
the connector should have. Its **User OAuth Token** (under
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

`read -s` does not echo what you paste, and `printf` is a bash builtin, so
the token never appears on screen, on a command line or in your shell
history. Run the last line once per key: a repeated key makes the file
`rejected`. The file's location, mode and checks are in
[Secrets file and admin](#3c-secrets-file-and-admin); never print the file.
Check it without reading it with `ls -l "$f"`, which shows `-rw-------` and
your user.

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

The connector keeps a token Slack accepts and reads the file again only
after Slack refuses it, so a new token replacing one that still works takes
effect only when serve restarts; a token Slack has already refused is
replaced at the next retry, within 5 minutes, with no restart
([When a change takes effect](#when-a-change-takes-effect)).

### Step 3: declare the instance

Declaring the first instance makes the state directory a connector
deployment for good, so put [`visibility.yaml`](#3d-visibilityyaml) and the
admin secret in place first
([A connector deployment is permanent](#a-connector-deployment-is-permanent)).

Add a `kind: slack` instance to `connectors.yaml` with the channels to read
and the token's key
([Instances](#instances)):

```yaml
instances:
  - name: work
    kind: slack
    channels:
      - C0EXAMPLE01
    token_key: slack_work_token
```

A channel's ID is shown at the bottom of the channel's details in Slack.
Nothing in the config names the token's owner: it is learnt from Slack
when the instance authenticates. With no DM key written, the instance
also reads the owner's DMs with bots in its allowlisted channels
([DMs with bots](#dms-with-bots)). Restart serve
([The restart rule](#the-restart-rule)):

```
recall supervise restart serve
```

Serve logs
`recall serve: connector instance "work" (slack) started: cycle interval 2m0s`,
and `recall status --state-dir <serve.state_dir>` shows the instance as
`backfilling` until every channel's history is read, then `ok`. A channel
the token's owner cannot read shows as `conversation_unavailable` while the
other channels are read.

### DMs with bots

With `dm_include` on (the default), the instance also reads the token
owner's 1:1 DMs with bots. A DM is read only when its other party:

1. is a current member of an allowlisted channel, or is on `dm_bots_add`;
2. is on `dm_bots_only`, when that key is present; and
3. is reported by Slack as a bot. A user whose bot flag is unknown is not
   a bot.

So the bots whose DMs are read are (the bots in an allowlisted channel plus
`dm_bots_add`) limited to `dm_bots_only` when it is present. Nothing else
is ever read: not group DMs, not DMs between bots (the token owner is not
in them), not the owner's DMs with humans or with themselves, and not a DM
with a bot that fails a condition. Those DMs leave no record in recall: no
conversation, no membership and no poster. DM selection never looks up in
Slack a human the owner DMs who is in no allowlisted channel and on no list;
that human leaves no poster record unless they are a member, author or
mention in an included conversation.

A DM's members are exactly the token owner and the bot, so under
[`visibility.yaml`](#3d-visibilityyaml) the bot sees its own DM, the token
owner sees it when listed in `human_callers`, and admin sees it. A grant
naming the DM's conversation reference would widen that like any grant, so
grant no DM.

The lists take Slack user IDs, the part after `work:` in a poster ID
([Find the bot's poster ID](#step-1-find-the-bots-poster-id)). To read the
DM with a bot that is in no allowlisted channel (`U0EXAMPLE01`), and to read
no DM other than that bot's and that of `U0EXAMPLE02`, a bot in
`C0EXAMPLE01`:

```yaml
instances:
  - name: work
    kind: slack
    channels:
      - C0EXAMPLE01
    token_key: slack_work_token
    dm_include: true
    dm_bots_add:
      - U0EXAMPLE01
    dm_bots_only:
      - U0EXAMPLE01
      - U0EXAMPLE02
```

- **Absent, `[]` and no value differ.** Absent `dm_bots_only` sets no
  limit; `dm_bots_only: []` admits no bot, so no DM is read; a key written
  with no value (`dm_bots_only:`) is refused (`empty_value`), because it
  could mean either. `dm_bots_add: []` adds no bot, like leaving it out.
- **A repeated ID counts once.** An entry that is not a valid user ID is
  refused (`malformed_user_id`); see [Invalid or missing file](#invalid-or-missing-file).
- **`dm_include: false` reads no DM.** Lists given with it are valid and
  have no effect.
- **Edits need a restart.** Serve reads `connectors.yaml` only at start
  ([The restart rule](#the-restart-rule)).

**The DM-list warning.** When `dm_bots_only` leaves out bots whose DM would
otherwise be read (each is in an allowlisted channel or on `dm_bots_add`,
and is a bot), status shows a DM-list warning on the instance. Every caller
sees the number of bots left out (`DM_LIST_WARNING_BOTS` in the table,
`dm_list_warning.bot_count` in JSON); only admin sees which bots
(`DM_LIST_EXCLUDED_POSTER`, `dm_list_warning.poster_ids`). The warning does
not change the instance's state. Either add the bot to `dm_bots_only` and
restart serve, or accept the exclusion and leave the warning. A bot in no
allowlisted channel and on neither list, such as an integration bot the
owner talks to directly, is left out with no warning: add it to
`dm_bots_add` to read its DM. The fields are in
[Connector deployment status](../reference/status.md#connector-deployment-status),
and reading the warning in
[Connector health and backfilling](upgrade-and-availability.md#connector-health-and-backfilling).

**A DM that stops qualifying keeps its history but loses its reader.** The
rule is applied every cycle. When a DM stops qualifying (Slack reports the
other party as not a bot, the bot leaves every allowlisted channel, its
last allowlisted channel is removed from `channels`, or the bot is dropped
from a list), the DM is no longer read and nothing is
deleted. Its membership is no longer refreshed, so once it is older than
[`membership_max_age`](#membership_max_age-and-the-cross-file-rule) the
DM's items become admin-only: the bot loses access to its own DM history
until the DM qualifies again. Before you narrow a list, remove a bot from
a channel or remove a channel from `channels`, decide whether each bot that
stops qualifying still needs its DM history.

**Timing.** A DM that qualifies through channel membership is first read in
the instance's second cycle, because the rule reads the channel membership
recorded by earlier cycles. After serve has been down longer than
`membership_max_age`, such DMs are left out for one cycle and read again
on the next; nothing is deleted.

### Thread replies: the horizon and D

The backfill reads each channel's full history and fetches every thread's
replies, whatever the thread's age. After that, each cycle re-reads the
newest D of each channel (`thread_reread_window`) and fetches the new
replies of every thread there. `thread_horizon` defaults to 30 days and D
to the horizon; set either in [`connectors.yaml`](#instances). With D
shorter than the horizon, the rest of the horizon is re-read once per
`rescan_period` ([How D is set](#how-d-is-set)). Replies to
threads older than the horizon are not tracked
([Replies to old threads are not tracked](#replies-to-old-threads-are-not-tracked)).
Status shows both windows for every instance, in the `THREAD_HORIZON` and
`REREAD_WINDOW` columns (`thread_horizon` and `thread_reread_window` in
JSON), as Go durations: `720h0m0s` is 30 days.

### Freshness: the trailing rescan

The per-cycle reads pick up new messages and new replies; the trailing
rescan picks up edits and deletes. Once per `rescan_period` (default `15m`),
each included conversation, channels and DMs alike, has its last
`rescan_window` (default `168h`, 7 days) of messages and thread replies read
again: an edit replaces the searchable text, and a message deleted in Slack
is deleted from recall. A conversation is rescanned only once its backfill is
complete.

- **The bound.** An edit or delete inside the window shows within the
  rescan period plus one cycle: about 17 minutes at the defaults (`15m`
  plus a `cycle_interval` of `2m`). A shorter `rescan_period` or
  `cycle_interval` shortens the bound and costs more requests per hour; a
  longer `rescan_window` reaches older edits and deletes and costs more
  requests per rescan.
- **The cost.** Each rescan reads `conversations.history` over the window
  and `conversations.replies` for the threads with replies in it. Its
  requests count toward the [request budget](#the-request-budget) and
  appear in the [request counts](#reading-the-request-counts).
- **The gaps.** Edits and deletes of messages older than the window are
  never picked up
  ([Edits and deletes older than the rescan window](#edits-and-deletes-older-than-the-rescan-window)).
  Replies under a parent older than the horizon are not rescanned
  ([Replies to old threads are not tracked](#replies-to-old-threads-are-not-tracked)).
- **Status.** Every caller sees both settings for each instance, in the
  `RESCAN_WINDOW` and `RESCAN_PERIOD` columns (`rescan_window` and
  `rescan_period` in JSON), as Go durations: `168h0m0s` and `15m0s` at the
  defaults.

Set either key in [`connectors.yaml`](#instances) and restart serve
([The restart rule](#the-restart-rule)). `recall status` reads
`connectors.yaml` itself, so it shows a new value even before serve
restarts. Serve runs with the new value once
`recall supervise restart serve` printed
`serve restarted: pid <old> -> pid <new>` and the supervisor block shows
serve `running`; `recall_status` over MCP shows serve's own values.

### How D is set

D (`thread_reread_window`) defaults to the full horizon, so each cycle
re-reads every thread inside the horizon. Leave it there unless the request
counts show that the per-cycle re-read does not fit the budget.

1. **Read the counts after backfill.** Once every included conversation's
   backfill is complete, read the per-method request counts as admin and
   compare them with the [request budget](#the-request-budget)
   ([The budget measurement](#the-budget-measurement)). The per-cycle
   re-read shows in `conversations.history` and `conversations.replies`.
2. **Lower D only if it does not fit.** Set `thread_reread_window` to the
   largest value that fits, preferably at least `168h` (7 days), and never
   above `thread_horizon`: a longer D is refused
   (`reread_window_over_horizon`). For instance `work`:

   ```yaml
   instances:
     - name: work
       kind: slack
       channels:
         - C0EXAMPLE01
       token_key: slack_work_token
       thread_reread_window: 168h
   ```

   Coverage does not change: the part of the horizon older than D is
   re-read once per `rescan_period`, so a reply to a thread older than D
   but inside the horizon lands within the rescan period plus one cycle,
   about 17 minutes at the defaults, instead of within a cycle
   ([Replies to threads older than D](#replies-to-threads-older-than-d)).
3. **Restart serve.** The new D applies only after a serve restart
   ([The restart rule](#the-restart-rule)):

   ```
   recall supervise restart serve
   ```

4. **Confirm it in status.** `recall status --state-dir <serve.state_dir>`
   shows the new D in the `REREAD_WINDOW` column (`thread_reread_window`
   in JSON). It reads `connectors.yaml` itself, so it shows the new D even
   before serve restarts. Serve runs with the new D once step 3 printed
   `serve restarted: pid <old> -> pid <new>` and the supervisor block
   shows serve `running`; `recall_status` over MCP shows serve's own
   values:

   ```
   CONNECTOR  STATE  LINE  LAST_SUCCESSFUL_CYCLE  THREAD_HORIZON  REREAD_WINDOW  RESCAN_WINDOW  RESCAN_PERIOD  RATE_LIMITED
   work       ok     -     2026-10-05T11:59:30Z   720h0m0s        168h0m0s       168h0m0s       15m0s          false
   ```

5. **Read the counts again.** After lowering D, wait about an hour after
   the restart before reading the counts again, so that the 60-minute
   counts hold only requests made with the new D.

recall never changes D, the horizon or the budget on its own. Record the
counts that led to a D in the rollout notes, never in the
repo.

### Rate limits

Slack's rate limits apply per method, per workspace, per app. The connector
relies on these tiers, re-verified on 2026-10-07 against Slack's rate-limits
page, the May-2025 rate-limit change for apps not approved for the Slack
Marketplace, and each method's reference page:

| Method | Slack tier | Floor (requests per minute) | Steady-state limit (requests per 60 minutes) |
|--------|-----------|-----------------------------|-----------------------------------------------|
| `auth.test` | Special | 100 | 3000 |
| `bots.info` | Tier 3 | 50 | 1500 |
| `conversations.history` | Tier 3 | 50 | 1500 |
| `conversations.info` | Tier 3 | 50 | 1500 |
| `conversations.members` | Tier 4 | 100 | 3000 |
| `conversations.replies` | Tier 3 | 50 | 1500 |
| `users.conversations` | Tier 3 | 50 | 1500 |
| `users.info` | Tier 4 | 100 | 3000 |

The connector app is an internal app, so it is exempt from the May-2025
cut, which limits `conversations.history` and `conversations.replies` to
one request per minute only for commercially distributed apps not approved
for the Marketplace. Slack states `auth.test` as "hundreds of requests per
minute"; recall uses the Tier 4 floor for it. The connector paces every
method to at most its floor in any one minute: a burst waits rather than
exceeds the floor, so a cycle may stretch.

### The request budget

- **Steady state:** each method stays at or below half its tier floor,
  judged on its count over the last 60 minutes: `last_60_minutes` at or
  below the steady-state limit in the table, which is 30 times the floor.
- **Bursts:** the backfill and the full poster refresh may reach the floor
  in a single minute (`busiest_minute`), never more. The full refresh runs
  every `poster_refresh_period` (default `30m`) and costs one `users.info`
  per known user poster and one `bots.info` per known bot-ID poster. If
  `users.info` or `bots.info` stays above its steady-state limit because
  many posters are known, raise `poster_refresh_period`
  ([Cycle settings](#cycle-settings)). This also delays renames: the full
  refresh is the only way a poster's new name reaches recall.
- **Every request counts:** successes, Slack errors, HTTP 429s, server
  errors, network failures and retries alike.

What a steady-state cycle costs, per included channel: one
`conversations.info`; one `conversations.history` per 200 top-level
messages in the newest D (at least one); `conversations.members` once per
200 members (`ceil(members/200)` requests); and `conversations.replies`
only for threads with new replies. `users.info` and `bots.info` are called
for a poster recall has not looked up since serve started, and a mentioned
user is looked up only when recall does not yet know the name. `auth.test`
is called once when the instance first authenticates and once per
authentication retry. Once per `rescan_period`, each included conversation
also costs its rescan's requests
([Freshness: the trailing rescan](#freshness-the-trailing-rescan)) and,
with D shorter than the horizon, the re-read of the horizon older than D
([How D is set](#how-d-is-set)). To compare these costs with the 60-minute
limits, multiply each by how often it runs in an hour: a per-cycle cost by
the cycles per hour, 30 at the default `cycle_interval` of `2m`, and a
per-period cost (the rescan plus the re-read of the horizon older than D)
by the periods per hour, 4 at the default `rescan_period` of `15m`. This is
arithmetic on the defaults, not a measurement.

### Reading the request counts

Only admin sees the counts. Run the
[admin status check](#admin-status-check) as admin
([Admin through the CLI](#admin-through-the-cli)): each connector entry
carries `request_counts`, one element per Web API method called in the last
60 minutes, with `method`, `last_60_minutes` and `busiest_minute`. Without
`--json` the same counts are the `CONNECTOR METHOD REQUESTS_LAST_60_MINUTES BUSIEST_MINUTE`
table after the connector table. The counts are written at the end of each
cycle, so a cycle in progress is not yet included. Every field is described
in [Connector deployment status](../reference/status.md#connector-deployment-status).

### Rate limited and `auth`

- **`rate_limited`:** Slack answered HTTP 429. The connector waits out
  Slack's `Retry-After` for that method and retries the call, so nothing is
  skipped and no action is needed. Status shows `rate_limited` (and
  `"rate_limited": true`) until a cycle meets no limit or a successful
  [panic health write](../architecture/ingester.md#isolation-and-restart)
  clears it. The connector already holds each method to its floor, so
  repeated 429s on a method whose counts are within the budget above mean
  Slack's real limit is lower than the documented tier, or something else
  shares the app's limit. Compare the method's counts with the budget; if
  they are within it, re-check the tiers ([Rate limits](#rate-limits)).
- **`auth`:** Slack refused the token, or the secrets file has no valid
  token under the instance's `token_key` (the detail names the key, never
  the value). The instance stops polling and the ingest path reads
  `not_operational`; indexed data stays queryable. Check that `token_key`
  names the secrets-file key and the token starts `xoxp-`, not a rotating
  app's `xoxe.xoxp-`. Status should show `admin secret: present`; otherwise
  check [Secrets file states](#secrets-file-states) for a loading problem.
  Fix the token in the secrets file
  ([Step 2](#step-2-install-the-app-and-store-the-token)).
  Polling resumes on its own at the next retry, within 5 minutes plus one
  `cycle_interval`, with no restart
  ([Connector health and backfilling](upgrade-and-availability.md#connector-health-and-backfilling)).
  Some `auth` codes concern one channel, such as `ekm_access_denied` and
  `team_access_not_granted`, yet stop the whole instance: clear them by
  removing that channel from `channels`, not by changing the token
  ([Which conversations](../architecture/ingester.md#which-conversations)).

### The budget measurement

**Operator-only** ([Running the Slack budget measurement](#running-the-slack-budget-measurement)).
Once every included conversation's backfill is `complete` in the
[admin status check](#admin-status-check), let the instance run for at
least 60 minutes, then read the request counts as admin. For each method,
compare `last_60_minutes` with its steady-state limit and `busiest_minute`
with its floor ([Rate limits](#rate-limits)). A 60-minute window that
contains a full poster refresh is part of steady state. Record the counts
and the comparison in the rollout notes, never in the repo.
When the per-cycle thread re-read does not fit, lower D
([How D is set](#how-d-is-set)).

---

## 3g. `topics.yaml`

`topics.yaml` sets the per-owner Topic caps. Every key is optional, and
most installs need no file at all.

### Location

`topics.yaml` sits at the root of the state directory, beside
`connectors.yaml`, `visibility.yaml` and `model_config.yaml`. Under the
supervisor, the state directory is `serve.state_dir` in `supervisor.yaml`, or
recall's default state directory when that key is unset.

An absent file, an empty file, and a file holding only whitespace, comments
or `null` all mean every default. A key the file does not set keeps its
default.

The caps come only from this file: never from an environment variable, a
flag, an MCP argument or the calling process.

### Caps and defaults

| Key | Meaning | Default |
|-----|---------|---------|
| `max_topics` | Topics per owner | `100` |
| `max_values` | Values per owner | `25000` |
| `max_storage_bytes` | Storage usage per owner, in bytes | `26214400` |
| `max_value_bytes` | Bytes per value | `4096` |
| `max_key_bytes` | Bytes per key (a display key or an alias) | `256` |

Each value is a positive whole number no larger than
`9223372036854775807` (the largest signed 64-bit integer), written as plain
decimal digits: an optional leading `+`, no leading zero, no quotes, no
underscores, and no hex, octal, float or tag.

### The sum rule

`max_key_bytes + max_value_bytes + 64` must not exceed the 8000-byte
embedding bound, with a key the file does not set counted at its default.
Beside the default `max_key_bytes` of 256, the largest valid
`max_value_bytes` is 7680 (256 + 7,680 + 64 = 8,000); 7681 breaks the rule.
The bound behind it is explained in [The embedding bound](#the-embedding-bound).

### The embedding bound

The Topic embedding input combines each value with its Topic's keys. The bound B is
8,000 bytes and the overhead is 64 bytes, the same for every model and
deployment; neither is configured. An add stores a value only when

```
the value's bytes + the Topic's key size + 64 <= 8000
```

The Topic's key size is the bytes of all its keys, plus one per key after the
first, and it counts whichever key the add used. The sum rule above keeps
`max_key_bytes + max_value_bytes + 64` within B, but the caps can change after
a Topic exists, so an add can be refused within every cap. For example, a
Topic created under `max_key_bytes: 4096` and `max_value_bytes: 1024` can hold
a 4,000-byte key. After the caps become `max_key_bytes: 256` and
`max_value_bytes: 7000`, which also pass the sum rule, a 3,000-byte value added
to that Topic is stored, but a 4,500-byte value passes `max_value_bytes` and is
refused with `values[<i>]: 8564 bytes with the Topic's keys exceeds the
8000-byte embedding bound` (4,500 + 4,000 + 64 = 8,564). The refusal changes
nothing. The rules and texts are in
[The embedding bound](../reference/topic-data.md#the-embedding-bound) of the
Topics chapter.

An alias add is checked against the same bound: the Topic's largest value, plus
the key size it would have after the call, plus 64, must stay within B. The key
size is the key bytes plus one per key after the first (see
[Keys and aliases](../reference/topic-data.md#keys-and-aliases)). With the default
caps (`max_value_bytes: 4096`, `max_key_bytes: 256`), a Topic holding a
4,096-byte value leaves 8,000 - 64 - 4,096 = 3,840 bytes of key size, for example
15 keys of 255 bytes (3,825 plus 14 separators is 3,839). A sixteenth 255-byte
alias passes `max_key_bytes` and every other cap and is still refused, because the
sum passes B: this is why an alias add can be refused within every cap. The
refusal changes nothing, and removing keys never fails the bound. The text and
the tier order are in
[The alias-add bound](../reference/topic-data.md#the-alias-add-bound).

A merge can also be refused within every cap: the largest value of either
Topic, both Topics' keys (including separators), and the overhead must fit
within B. See [The merge bound](../reference/topic-data.md#the-merge-bound).

### Topic query deployment rule

The embedder must accept at least B + 64 = **8,064 tokens per input, whole**.
For TEI, set `--max-batch-tokens` and any `--max-input-length` to at least
8,064. The dedicated-mode `--max-batch-tokens 8192` documented here complies.
On a compliant deployment, every valid Topic query of at most 8,000 bytes
fits whole.

Semantic and hybrid Topic queries forbid truncation. A deployment that cannot
accept the query whole refuses it with
`text: too long for the embedding backend; shorten the query`; it never
truncates it. Value embedding also forbids truncation: a value whose embedding
text exceeds the deployment's per-input limit enters the failed state.
Shared mode's `--max-batch-tokens 4096` does not meet this rule: queries over
that limit receive the refusal, and values whose embedding text exceeds 4,096
tokens fail whole. Typical English values are unaffected.

### How Topics share the embedder

`recall serve` embeds new and pending Topic values in the background, never
during the add. They become searchable by meaning without caller action.
Values added while no serve runs, or while its embedder is down, wait as
pending and catch up once serve and the embedder are available.

Ordinary Topic work runs in this order:

1. New and pending values.
2. Re-embedding after key changes.
3. Retries of failed values whose backoff has elapsed.

The [Topic re-embed backlog](upgrade-and-availability.md#during-the-topic-re-embed-phase)
ranks below all of this work. Each Topic-side batch holds at most 32 inputs.
While both wait, one Topic work batch alternates with a message batch;
message work gets at least every other batch. Either side runs alone when the
other has no work. The gate record verifies that a message batch never waits
behind more than one Topic-side batch, so its delay behind Topic work is at
most the time to embed one batch of at most 32 bounded inputs. Topic work
never stalls new-message searchability. Embedding a Topic search's query is
outside this rule.

After a model upgrade completes, values that had a vector or were failed
when the upgrade began are re-embedded with the new model in the Topic
re-embed backlog. That backlog ranks below message work
and ordinary Topic work, and its batches start only when neither waits.
Backlog batches follow the Topic-side batch limit and interleaving rule
above. A running message backfill, or steady message work, therefore lengthens
the phase while keeping the same recorded bound on message delay.

Values already failed when the upgrade starts wait for this phase and retry
with the new model at backlog rank. Backlog values that fail during the phase
also retry there after backoff. The phase ends automatically once every live
backlog value has a new-model vector or is failed, and every value failed
when the phase began has had an attempt with the new model during it. Removed
values and deleted Topics need no attempt. Any value still failed at the end
returns to ordinary Topic work, last, once its backoff has elapsed. New and
pending values keep their ordinary retry handling. The
[upgrade runbook](upgrade-and-availability.md#during-the-topic-re-embed-phase)
describes search availability and restarts during the phase.

Serve logs numeric worker events as
`recall serve: topic embed: class=<class> count=<n>`. Classes are `success`,
`refused_whole`, `malformed`, `unavailable`, `applied`, `discarded`,
`selection_failed`, `write_failed`, `phase_ended`, `phase_superseded` and
`phase_check_failed`. These lines never contain key, alias
or value text, or backend error text.

With a healthy embedder, the declared freshness targets for a new value are
60 seconds while no message work waits throughout that window and 120 seconds
otherwise. They apply to values of at most 1 KiB of English text, key size at
most 768 bytes and at most 1,000 values in the freshness backlog. The target
also applies during a message backfill of at least 50,000 pending items, a model
upgrade or a Topic re-embed phase, and with 20,000 values awaiting re-embedding
after key changes. These are
declared targets; release measurements against the real embedder remain
pending. Watch `pending` drain and check `failed` through the existing
[admin status check](#admin-status-check).

Adding or removing an alias re-embeds every value of that Topic; a merge
re-embeds every value of the merged Topic. Successive changes before processing
coalesce into one embedding per value, and a call that changes no key causes
none. Key-change re-embedding waits until the message upgrade completes.

#### Key-change freshness target

The target is for every nonfailed value to match semantically on the changed
keys, or later keys, within 60 seconds of the call returning if no message work
waits throughout that window, and within 120 seconds otherwise. It applies with
a healthy embedder, no model upgrade or Topic re-embed phase running, at most
250 new or pending values, and at most 500 values awaiting re-embedding including
this change. Values must be at most 1 KiB of English text, in Topics with key
size at most 768 bytes. This is a declared target awaiting release measurement.
Meanwhile values stay searchable on their previous keys. Watch admin status's
`awaiting re-embedding` drain to 0 using the existing
[admin status check](#admin-status-check).

### Topic vector storage

See [Topic disk footprint](#topic-disk-footprint) for steady use, churn and
the temporary increase during a model upgrade.

### Example file

```yaml
max_topics: 200
max_value_bytes: 2048
```

This file raises `max_topics` to 200 and lowers `max_value_bytes` to 2048;
the other three caps keep their defaults.

### Invalid `topics.yaml`

An invalid file reports one problem: the highest class below that applies,
then the earliest position in the file. In precedence order:

| Class | Problem text |
|-------|--------------|
| The file exists but cannot be read | `file unreadable` |
| Not one YAML document, or a repeated key | `not parsable as YAML` |
| A key not in the table above | `unknown key` |
| A root that is not a mapping, or a value that is not a whole number | `value of the wrong type` |
| A key with no value (`null`, `~`, nothing, or an empty string) | `empty value` |
| A whole number above `9223372036854775807` | `whole number too large` |
| A whole number at or below zero | `not positive` |
| The [sum rule](#the-sum-rule) is broken | `max_key_bytes + max_value_bytes + 64 exceeds the 8000-byte embedding bound` |

The error line is:

```
recall: topics config "<state-dir>/topics.yaml" invalid: <problem> (key <key>, line <n>)
```

The parenthetical names only what applies, and is left out when nothing
does. The key is always one from the table above: an unknown key, and a
repeated key at the root, are reported by line only. The sum rule names no
key; its line is the later of the `max_key_bytes` and `max_value_bytes`
lines the file sets. No value from the file is ever echoed.

A file holding only `max_topics: 0` gives:

```
recall: topics config "<state-dir>/topics.yaml" invalid: not positive (key max_topics, line 1)
```

A file setting `max_key_bytes: 256` on line 1 and `max_value_bytes: 7681` on
line 2 gives:

```
recall: topics config "<state-dir>/topics.yaml" invalid: max_key_bytes + max_value_bytes + 64 exceeds the 8000-byte embedding bound (line 2)
```

With an invalid file:

- `recall serve` refuses to start. It prints the one line on stderr and exits
  1, before it writes anything. Under the supervisor, serve is relaunched
  under the restart backoff until the file is fixed (see
  [Relaunch and adoption](#relaunch-and-adoption)).
- Every `recall topic` command fails the same way: it prints the one line
  on stderr, exits 1 and prints nothing on stdout. It reads the file on
  every call, right after it parses its arguments and before it reads
  anything else (the database included).
- `recall status` and every other command behave exactly as without the
  file; status does not report it.
- The check reads only the file: it never needs the embedder, so serve
  refuses an invalid file even while the embedder is down.

### Changing a cap

Serve reads `topics.yaml` once, at start, and nothing watches it. Edit the
file, then restart serve:

```
recall supervise restart serve
```

The new caps (or, after a deletion, the defaults) take effect at that start.
A `recall topic` command reads the file afresh on each call, so it shows an
edit, or a deletion, on its next invocation without a restart.

### Topic disk footprint

At the default caps, each owner uses about 98 MiB of vectors (25,000 values
with 1,024 four-byte numbers each), up to 25 MiB of text plus the full-text
index, and roughly 150 to 250 MiB overall; 7 owners use about 1 to 1.7 GiB.
These figures assume at most 768 bytes of keys per Topic. Larger key sets
add index space roughly in proportion to key size times value count, up to
roughly 200 MB per owner at the extreme 7,935-byte key size, which requires
very short values. After churn and once clean-up has run, vectors take at
most about 1.5 times their size plus 4 MiB: about 150 MiB of vectors and
about 215 MiB overall per owner at the caps, or about 1.5 GiB for 7 owners,
plus 4 MiB per owner for each earlier model. Vector storage roughly doubles
for a time during a model upgrade, until the background deletion pass after
the Topic re-embed phase has run. Removing values or deleting Topics does
not shrink the database file: freed pages go to SQLite's freelist and later
writes reuse them, so the file stays at its high-water mark; returning that
space to the filesystem requires VACUUM.

SQLite also allows an 8 MiB page cache per pooled database connection,
allocated as needed; this is per connection, not per Topic owner. Include
these caches alongside other SQLite and WASM allocations when sizing process
memory. The [storage design](../architecture/topics.md#10-storage-and-isolation)
explains the vector-work allowance.

### Topic write results

CLI and MCP Topic writes report their atomic completion state. Add confirms
`stored` values; remove confirms `not_stored` values; delete confirms `absent`;
alias add confirms `set` and alias remove confirms `not_set`; merge confirms
`merged`. With unchanged relevant state, repeating a request gives the same
result without extra values, keys, usage or embedding work. The stdio bridge
reconnects and retries each of these six writes once after connection loss,
keeping the arguments and caller declaration unchanged. The complete
[current-key result and retry contract](../reference/topic-overview.md#topic-write-results-and-retries)
covers missing targets and concurrent writes.

### How Topic writes are bounded

Topic work uses bounded transactions and batch spacing to limit how long it
holds SQLite's shared write lock. These bounds need no setting:

- No Topic transaction changes more than 1,000 value, index and vector rows.
  The 250 ms write-lock ceiling remains a release measurement target until an
  authorized real-model check records it on final code.
- Topic batch transactions leave at least 150 ms between them, across every
  process that writes Topics.
- Add/remove accept at most 500 supplied values per call, and alias
  add/remove accept at most 500 supplied aliases, duplicates included. Keep
  each call within 1 MiB of raw text too. Use explicit bounded calls for
  larger lists; each is independently atomic. Delete and merge are exempt
  from the supplied-item limit. The complete input rules are in
  [Topic input](../reference/topic-data.md#topic-input).
- A permitted add, remove or alias add whose checks exceed the read bounds,
  or a merge whose from-Topic holds more than 1,000 live values, is
  staged under the bot's write lease: it runs in batches,
  then becomes visible in one small commit. That
  bot's other Topic writes wait for it, with no time limit; a write queued
  behind several staged calls waits for all of them. A delete is one
  transaction and takes no owner lease. Reads and other bots' writes do not
  wait for this bot's lease. Writes still share SQLite's writer lock, including
  message search's synchronous query-log write, so they can wait for a Topic
  transaction to finish.
  Merges can also stage below their source-count threshold when their checks
  exceed a transaction's read bounds. The public input limit does not bound
  alias re-embedding or merge/delete work to 500 existing values.
- A staged add, remove, alias add or merge that is interrupted leaves nothing visible. One that is
  killed holds that bot's other writes for about 30 seconds after its last
  renewal of the lease, then they proceed.

What a caller sees while a write waits, and how an interrupted add ends, is
in [Large adds](../reference/topic-writes.md#large-adds); a staged remove behaves the
same way, as
[Removing values and deleting Topics](../reference/topic-writes.md#removing-values-and-deleting-topics)
says, and so does a staged alias add, as
[Staged alias adds](../reference/topic-writes.md#staged-alias-adds) says. Merges follow
[Staged merges](../reference/topic-writes.md#staged-merges).

**Space is reclaimed after the call returns.** A remove or delete takes values
out of every result at once, and a merge collapses duplicate values and removes
the from-Topic at once. Abandoned staged values are never visible. A remove
within the inline limits deletes its rows at once; rows left by larger removes,
deletes, merges and abandoned stages, and the space of replaced vectors
(including re-embedding after key changes and upgrades), are reclaimed by
background clean-up in `recall serve`, in small spaced batches. Clean-up pauses while a
message upgrade runs and continues when it completes. It never changes a result
or a usage figure. See [Topic disk footprint](#topic-disk-footprint) for
freelist reuse and VACUUM. A deployment that
only runs the one-shot `recall` commands, with no `recall serve`, never reclaims
these rows.

**Reclaiming a retired bot's space.** Admin deletes the bot's Topics one at a
time; there is no bulk delete. Each delete frees that bot's usage at once, and
clean-up reclaims the rows afterwards as described above. Load the admin secret
as in [Admin through the CLI](#admin-through-the-cli), then list the bot's
Topics, delete each one through its display key (`list --json` shows each key
exactly), and check the usage:

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
  recall topic owners --principal-env ADMIN_CALLER --state-dir <serve.state_dir>
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
  recall topic list --principal-env ADMIN_CALLER --owner work:U0EXAMPLE01 --state-dir <serve.state_dir>
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
  recall topic delete "Example Person" --principal-env ADMIN_CALLER --owner work:U0EXAMPLE01 --state-dir <serve.state_dir>
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
  recall topic usage --principal-env ADMIN_CALLER --owner work:U0EXAMPLE01 --state-dir <serve.state_dir>
```

Repeat the `delete` for each Topic the `list` shows, and run `list` again until
it returns no rows. A `list` page holds 25 Topics unless `--k` says otherwise,
so a bot with more Topics needs the delete-and-list cycle more than once. A
`delete` reports `state: absent`, including when the Topic is already missing.
With unchanged relevant state, a repeat returns the same result. The commands are in
[`recall topic delete`](../reference/topic-writes.md#recall-topic-delete).

---

## 4. Embedding sidecar (embedder)

**Model:** `Qwen/Qwen3-Embedding-0.6B` (1024-dimensional vectors)  
**Server:** the GPU build of TEI (`text-embeddings-router`)  
**Port:** `embedder.port`, default `8080`, on `127.0.0.1`

The [supervisor](#supervisor) launches the embedder from the `embedder` keys
of its [config file](#config-file) and keeps it running. It runs on the GPU,
on the device the [device rule](#device-rule) picks at each launch: one MIG
device of a GPU partitioned into MIG devices, or a whole GPU when the host
lists no MIG device. There is no CPU fallback. When the embedder cannot be
started, status shows why (see [Health check](#health-check)), the
supervisor retries under the restart backoff, and serve runs degraded (see
[Query modes while the query path is down](upgrade-and-availability.md#query-modes-while-the-query-path-is-down)).

The embedder loads its model offline from the recall-owned hub cache at
`embedder.model`; starting it downloads nothing.
[Provisioning](#provisioning) fills that cache and proves the embedder runs
on the GPU.

The embedder's health endpoint is `GET /info`. The supervisor uses it for
readiness, and serve's availability probe uses it to report the embedder up
or down.

The embedder is stateless with respect to the recall corpus. Restarting it
(`recall supervise restart embedder`) loses no data.

The supervisor points supervised serve at the embedder on `embedder.port`
(see [Child environments](#child-environments)); to move it, change
`embedder.port` and restart the supervisor. `RECALL_TEI_ENDPOINT` applies
only to a foreground `recall serve` (§6) and one-shot commands such as
`recall query`, `recall topic search` and `recall status`, when the embedder is not on the default
port:

```
export RECALL_TEI_ENDPOINT=http://127.0.0.1:<embedder.port>
```

The endpoint must be a loopback URL (`127.0.0.1`, `::1`, or `localhost`).
Non-loopback endpoints are refused at construction.

### Embedder tier selection

`recall` supports two embedder tiers, selected by `RECALL_EMBEDDER`:

| `RECALL_EMBEDDER` value | Tier | Description |
|-------------------------|------|-------------|
| unset or `tei` | Real TEI (default) | Connects to the loopback TEI sidecar. Production path. |
| `fake` | Deterministic fake | In-process concept-basis fake embedder. Offline / test use only. |
| Any other value | Unknown | Resolution fails with `RECALL_EMBEDDER="<value>": unknown tier (want "tei" or "fake")`. Command behavior is described below. |

**Default:** When `RECALL_EMBEDDER` is unset or empty, the real TEI tier is used.

`recall topic search` resolves an embedder lazily, only for semantic and hybrid
after argument and cursor validation. A resolution failure produces the fixed
Topic refusal `embedding backend unavailable`, without resolver details.
Lexical search and every other Topic command never consult embedder settings.
`recall query` resolves eagerly and exits on a resolution error; a one-shot
`recall status` reports the embedder down. `recall serve` follows the
[explicit model-config startup rule](#four-startup-refusal-cases).

**Fake tier (`RECALL_EMBEDDER=fake`):**

Requires `RECALL_FAKE_CONCEPT_TABLE` to be set to the path of a concept-table JSON
file. The JSON shape is `{"concept-a": ["kw1", "kw2"], ...}` — a map from concept
name to a list of keywords that the fake uses as a deterministic basis for embedding.

```
export RECALL_EMBEDDER=fake
export RECALL_FAKE_CONCEPT_TABLE=/path/to/concepts.json
```

If `RECALL_EMBEDDER=fake` but `RECALL_FAKE_CONCEPT_TABLE` is unset or the file is
missing or malformed, the behavior differs by command:

- **`recall query`:** exits non-zero on this construction error.
  If `RECALL_FAKE_CONCEPT_TABLE` is unset, the error contains both env vars:

  ```
  RECALL_EMBEDDER=fake requires RECALL_FAKE_CONCEPT_TABLE to point at a JSON concept-table file
  ```

  If the path is set but the file is missing or malformed, `fake.LoadConceptTable`
  returns the underlying I/O or JSON parse error.
- **`recall serve`:** a valid explicit model config permits the degraded
  startup routes above; without it, the original resolver error takes priority.
- **`recall topic search`:** semantic and hybrid give the fixed Topic
  unavailable refusal; lexical and other Topic commands are unaffected.
- **One-shot `recall status`:** the embedder health seam is disabled and status
  reports the embedder down, the same as an unreachable TEI sidecar.

The fake tier is the main input to the eval suite (`test/eval`), which uses it to run
offline without a GPU. It is not intended for production deployments.

---

## 5. Chunking sidecar (chunker)

**Model:** `Qwen2.5-7B-Instruct` quantized GGUF, Q5_K_M class, in two split
parts  
**Server:** llama-server, on the CPU or a GPU, as `chunker.device_mode` says  
**Port:** `chunker.port`, default `8081`, on `127.0.0.1`

The [supervisor](#supervisor) launches the chunker from the `chunker` keys
of its [config file](#config-file) and keeps it running.
`chunker.device_mode` says where it runs. The supervisor owns the device:
it adds `--n-gpu-layers` after `chunker.args` and sets the chunker's
`CUDA_VISIBLE_DEVICES` (see [Child environments](#child-environments)):

| `chunker.device_mode` | Where the chunker runs | llama-server build |
|---|---|---|
| `cpu` (default) | On the CPU, with `--n-gpu-layers 0` and an empty `CUDA_VISIBLE_DEVICES`, which hides every CUDA device even from a CUDA build. The supervisor runs no `nvidia-smi` for it | The CPU build, or a CUDA build whose CUDA libraries resolve |
| `dedicated` | On a GPU or MIG device of its own that does not overlap the embedder's: `chunker.device` when set, else picked at each launch (see [Device rule](#device-rule)). `--n-gpu-layers 999` | A CUDA build ([step 5](#step-5-cuda-chunker-only-for-a-gpu-mode)) |
| `shared` | On the embedder's device, both resident at once. `--n-gpu-layers 999` | A CUDA build ([step 5](#step-5-cuda-chunker-only-for-a-gpu-mode)) |

The supported chunker builds are llama.cpp's CPU build and a CUDA build.
`CUDA_VISIBLE_DEVICES` hides CUDA devices only: a build on another GPU
backend, such as Vulkan or SYCL, ignores it, so `cpu` mode cannot keep such
a build off its GPU.

Use `dedicated` on a host with a second GPU or MIG device, and `shared` on
a host with one GPU whose memory holds both sidecars at their peaks: the
chunker with the caps below holds about 6 GB, and the embedder's peak
depends on its `--max-batch-tokens` (see [Config file](#config-file)). On a
24 GB device, `shared` mode takes `"--max-batch-tokens", "4096"` in
`embedder.args`, with its other two arguments unchanged; this is below the
[Topic query deployment rule](#topic-query-deployment-rule) for values and queries:

```yaml
embedder:
  args: ["--dtype", "float32", "--max-batch-tokens", "4096", "--max-batch-requests", "1"]
```

Both sidecars together then peak at about 14 GB, measured under full load
from both at once, and hold about 9 GB at rest. With 8192 the embedder
alone peaks at about 20 GB and runs out of memory beside the chunker. 4096
is the measured value to use. 6144 truncates fewer chunks and should also
fit, at an estimated 19 GB together: the two sidecars' peaks measured
separately and summed, not measured together. Under full load from both
at once each slows down, but both keep making progress. On
a device too small for both, use `cpu`. On a 24 GB MIG device a chunking
request runs about 30 times faster on the GPU than on the CPU.

A GPU mode never falls back. When no device can be used, the chunker is
`not_started` with the reason in status (see [Health check](#health-check)),
the supervisor retries under the restart backoff, serve starts degraded
once `readiness_bound` expires, and ingest reports `chunking backend
unavailable` until the chunker runs. The chunker is never launched on the
CPU instead, and in `dedicated` mode never on the embedder's device. At
each launch attempt that reaches device placement, `supervisor.log` gets
`chunker: device_mode <mode>`, and in a GPU mode, once a device is chosen,
`chunker: device <uuid> (GPU <i>[, MIG device <j>])`. An attempt held back
by a [port conflict](#port-conflicts) ends before device placement and logs
neither.

The `--ctx-size`, `--parallel` and `--threads` caps are explained under
[Config file](#config-file):

```yaml
chunker:
  # device_mode: cpu
  args: ["--ctx-size", "16384", "--parallel", "1", "--threads", "8"]
```

Confirm the start after the chunker reaches `running`. `chunker.log` (see
[Logs](#logs)) is appended to across launches, so record its line count
before the chunker is launched or restarted:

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
   is roughly the model's size plus a GB or two (about 7 GB with the
   caps above), not tens of GB:

   ```
   grep VmRSS /proc/<pid>/status
   ```

5. Nothing of the GPU is in use. With the CPU build, no CUDA, GPU or
   offload line is in the log since the mark, and no CUDA library is
   mapped into the process. Both commands print nothing (if the log
   rotated, so it now holds fewer lines than the mark, read the whole file
   instead):

   ```
   tail -n +"$((chunker_log_mark + 1))" <log_dir>/chunker.log | grep -i -E 'cuda|gpu|offload'
   grep -i cuda /proc/<pid>/maps
   ```

   A CUDA build loads its CUDA libraries in `cpu` mode too, so neither
   command applies to it. For a CUDA build, check 2's empty
   `CUDA_VISIBLE_DEVICES` is the proof, and the "Processes" table of plain
   `nvidia-smi` lists no `llama-server` process.

In a GPU mode, run the [chunker GPU proof](#chunker-gpu-proof) instead of
checks 4 and 5.

A failed check means `chunker.device_mode` or `chunker.args` is wrong or not
applied: fix it, then run `recall supervise stop` and the start command (the
supervisor reads its config only at start).

`chunker.model` is the model's first part; llama-server finds and loads the
other part itself. The parts stay as [provisioning](#provisioning) downloads
them and are never merged. The chunker's health endpoint is `GET /health`,
which answers 503 while the model loads.

The chunker is a background pipeline worker that produces chunk rows (FTS and
vector) from ingested items. Those chunk rows are used by the query path for
direct chunk retrieval (FTS and KNN on chunk text/embeddings) across both
surfaces (CLI, MCP). The sidecar itself is never called during retrieval
— it is called at ingest time to build the chunk rows that retrieval then reads.

If the sidecar is unavailable, the query path stays operational (chunk rows
already in the store continue to be searched); the ingest path reports
`not_operational` with reason `chunking backend unavailable` because new items
cannot be chunked until the sidecar recovers.

**Backfill guarantee.** Chunk rows are guaranteed present for all eligible
historical data because the ChunkWorker processes all `pending_chunk` rows
regardless of when items were originally ingested. Any item ingested before the
chunker started (or while the chunker was lagged) accumulates a `pending_chunk`
row that is processed on the next ChunkWorker drain cycle — no separate backfill
path or operator action is required. The exception is a piece of two or
three messages whose chunk text the embedder refuses even on its own: it
is left without a chunk, and its messages stay searchable on their own
(see [Chunk and summary worker log lines](#chunk-and-summary-worker-log-lines)).

Like the embedder, the chunker is stateless. Restarting it
(`recall supervise restart chunker`) loses no data.

The supervisor points supervised serve at the chunker on `chunker.port`; to
move it, change `chunker.port` and restart the supervisor.
`RECALL_LLM_ENDPOINT` applies only to a foreground `recall serve` (§6) and
one-shot commands such as `recall status`, when the chunker is not on the
default port:

```
export RECALL_LLM_ENDPOINT=http://127.0.0.1:<chunker.port>
```

### Chunk and summary worker log lines

The chunk and summary workers inside `recall serve` write a line to serve's
stderr (`serve.log` under the supervisor, see [Logs](#logs)) when a queue
row needs a workaround, is retried or fails. `recall status` does not show
these rows; this log is where they appear. A chunk worker line names the
row and its conversation, a summary worker line the row and its chunk:

```
recall chunk worker: row <id> (source "<source>", scope "<scope>"): <event>
recall summary worker: row <id> (chunk <chunk id>): <event>
```

A row whose stored payload cannot be read is `failed`; its line names only
the row: `row <id>: malformed payload, marked failed`.

A chunk row that completed after a workaround gets one line, with one or
both of these events, separated by `; `:

| `<event>` | Meaning |
|-----------|---------|
| `tier-2 resolver rejected a request for <n> boundaries: <error>; bisected into <m> more requests, <k> boundaries left as splits` | The chunker refused or garbled one of the row's boundary requests (`<error>` says how), so recall split it into smaller requests. A request holds at most 4 boundaries and at most 1,800 bytes of their messages as shown to the chunker (fewer boundaries when the messages are long), but always at least one: `<n>` is the size of the first one refused, and `<m>` counts the smaller requests for the whole row. The `<k>` boundaries the chunker refused even one at a time stay as splits, which only makes chunks smaller. When the chunker refused every request of the row but answered recall's check, the event ends with `(it rejected every request for this row, but still answers others)`. |
| `embedder rejected the chunk text of a span of <n> items: <error>; split it and wrote the pieces it accepted` | The embedder refused one chunk's text, so recall wrote it as smaller chunks where it could. Refused pieces of two or three messages, too small to split, add `; gave up on <k> pieces it still rejected, left unchunked and skipped by later rows until one of their items is edited or deleted, or recall restarts: items <first>-<last>, …` (item IDs; five pieces at most, then `and <j> more`). Those messages get no chunk but stay searchable on their own. |

Here, “edited” includes a stored metadata update to thread grouping,
such as a late reply giving its root a thread key. After a text or grouping
change, deletion, or `recall serve` restart, the piece's remaining messages
are retried when later queued work for that conversation runs. Restart clears
the memory; it does not recreate completed jobs.

Retries and failures:

| `<event>` | Meaning |
|-----------|---------|
| `will retry: the chunker appears to refuse every request, not only this row's (check its context size per slot, version and model); its latest rejection: <error>` | The chunker refused this row's request and is not known to answer any other: it refused recall's latest check, has answered nothing since serve started, or (summary rows) the chunk recall checks with has since changed or been deleted. The fault is then the sidecar, not the row, so nothing is split, given up or counted against the row. The embedder's line reads `the embedder appears to refuse every request, not only this row's (check its maximum input length, version and model)`. |
| `will retry: could not check whether the <chunker or embedder> still answers other requests, its probe failed: <error>; its latest rejection: <error>` | The sidecar refused this row's request, then could not be reached for the check. Retried like an outage. |
| `will retry: <error>`, any other `<error>` | The sidecar is down, busy or timed out, or its endpoint or credentials are wrong. A chunk row's next attempt reuses the boundary verdicts the chunker already gave it. |
| `rejected (<n> of 3 before failing), will retry: <error>` | Summary rows only. The chunker refused or garbled this row's own summary request while it answers others. |
| `rejected 3 times, marked failed; the chunk keeps no topic summary: <error>` | Summary rows only. The row is `failed` and is never retried, not even after a restart. The chunk is still searchable. |

Retry lines are written at most once a minute per worker. The next line
of any kind after left-out retries ends with
`(plus <n> retries not logged)`. A chunk worker retry line lists its
attempt's workarounds in `[…]` after `<error>` and before that count;
there the embedder event ends with
`; <k> pieces too small to split were still rejected` instead of
`gave up on …`, since the row did not complete.

What to do:

- **Occasional `tier-2 resolver rejected` or `embedder rejected` lines:**
  nothing; chunking goes on. If `tier-2 resolver rejected` lines are
  frequent, `<error>` and `chunker.log` show why; with
  `exceeds the available context size`, a larger `--ctx-size` saves the
  extra requests. For an `embedder rejected` line, `embedder.log` shows
  the refused request.
- **`appears to refuse every request` lines that keep coming:** for the
  chunker, its context per slot (`--ctx-size` divided by `--parallel`) is
  too small for any request, or the llama-server binary or model is not
  the provisioned one. Raise `--ctx-size` in `chunker.args` (a larger
  context takes more RAM) or restore the binary and model, run
  `recall supervise stop` and the start command, and repeat the four
  checks above; check 3 then reports the new `n_ctx`. For the embedder,
  `embedder.log` shows the refused requests. The rows wait meanwhile and
  resume within a minute of the fix. Until a sidecar has answered a
  request since serve started, recall cannot tell a row's own refusal
  from this, so one such line just after a start, followed by normal
  progress, needs no action.
- **Other `will retry` lines that keep coming, `could not check`
  included:** fix the sidecar named in `<error>`: its row in
  [Health check](#health-check), its log and its port. The rows drain
  once it answers.
- **Summary `rejected` lines:** `<error>` and `chunker.log` show the
  refusal. With `exceeds the available context size`, raise `--ctx-size`
  as above; rows already `failed` stay without a topic summary.

---

## Provisioning

Provisioning puts in place exactly what the two sidecars need, in this order:

1. [the embedding model](#step-1-embedding-model), into the recall-owned hub
   cache;
2. [the GPU attempt and proof](#step-2-gpu-attempt-and-proof), with the
   embedding binary on the system's CUDA runtime;
3. [a CUDA runtime of 12.8 or later](#step-3-cuda-runtime-only-if-step-2-failed),
   only if step 2 failed, then the GPU attempt and proof again;
4. [the chunking model](#step-4-chunking-model), as its split parts;
5. [a CUDA build of the chunker](#step-5-cuda-chunker-only-for-a-gpu-mode),
   only to run the chunker on a GPU (`chunker.device_mode` `dedicated` or
   `shared`), then the [chunker GPU proof](#chunker-gpu-proof).

The procedure is repeatable and idempotent: each step starts by checking
whether it is already done, and a finished step changes nothing when run
again. It reuses the sidecar binaries already on the host, except the CUDA
chunker step 5 fetches or builds, and leaves no archives and no build
intermediates. It is the only thing that downloads
anything; starting a sidecar never does. The [rules](#provisioning-rules)
the steps follow are listed after them.

### Before you start

The commands below use these placeholders. Replace them with absolute paths
on your host; they go into your own `supervisor.yaml`, never into a tracked
file:

| Placeholder | What it is |
|-------------|------------|
| `<recall sidecar dir>` | A recall-owned directory for the models and, if fetched, the CUDA runtime. Put it outside the state directory and outside every checkout, on the filesystem that holds the state directory |
| `<embedder binary>` | The GPU build of TEI's `text-embeddings-router` already on the host (`embedder.binary`); the README's install step 3 shows which build fits which GPU and how to build it |
| `<chunker binary>` | llama-server already on the host (`chunker.binary`), such as llama.cpp's prebuilt CPU release archive (README install step 3). Step 5 replaces it with a CUDA build for a GPU mode |
| `<serve.state_dir>` | The supervised state directory (see [Supervised state directory](#supervised-state-directory)) |
| `<log_dir>` | The supervisor's log directory (see [Logs](#logs)) |

Provisioning creates this layout:

```
<recall sidecar dir>/
  hub/            embedder.model, the embedding model's hub cache root
  chunker/        the chunking model's two parts; chunker.model is the first
  cuda-runtime/   embedder.runtime_lib_dir; only if step 3 runs
  cuda-download/  step 3's archives; transient, deleted by step 3
  llama-cuda/     the CUDA build of llama-server; only if step 5 runs
  chunker-build/  step 5's CUDA toolkit, source and build; transient, deleted by step 5
```

Check before step 1:

- `curl`, `python3`, `tar` with xz support and `ldd` are installed.
- `nvidia-smi` is found on the supervisor's minimal `PATH`. The supervisor
  finds it only there, with no fixed-location fallback; when it is missing,
  neither the embedder nor a chunker in a GPU mode is ever launched
  (`nvidia-smi -L could not be run`). This must print a path:

  ```
  env -i PATH=/usr/local/bin:/usr/bin:/bin sh -c 'command -v nvidia-smi'
  ```

- `nvidia-smi -L` lists the GPU, and its MIG devices when MIG is on.
- recall is installed (see [Install](#install)). If a respawn loop is
  already running, for example from the autostart entry, stop it first with
  `recall supervise stop`; step 2 starts it.
- Nothing listens on `embedder.port` or `chunker.port` (defaults `8080` and
  `8081`). The supervisor never launches a sidecar on a port another process
  holds (see [Port conflicts](#port-conflicts)). Check each port:

  ```
  ss -ltnp 'sport = :<embedder.port>'
  ss -ltnp 'sport = :<chunker.port>'
  ```

  Each command prints only its header line
  (`State Recv-Q Send-Q Local Address:Port Peer Address:Port Process`) when
  the port is free. A `LISTEN` row means the port is held; its `Process`
  column, as `users:(("<name>",pid=<pid>,fd=<fd>))`, names the holder (only
  for processes you own; for another user's process it is empty). If the
  holder is a sidecar you started by hand, stop it. Never stop or kill a
  process you cannot identify as your own: tell the deployment's owner, or
  set a free port in `supervisor.yaml`.

First, if `<serve.state_dir>` already holds a database that recorded an
`embedding_model` other than `Qwen/Qwen3-Embedding-0.6B`, for example the
bare name `Qwen3-Embedding-0.6B` without the `<org>/` prefix, the
first supervised start treats this as a model change and re-embeds
everything (see the [upgrade runbook](upgrade-and-availability.md#what-a-model-upgrade-does)).
If the old database holds Topics (admin `recall topic owners` lists any), keep it and accept the model upgrade, which keeps them.
Use a fresh state directory, or accept that upgrade knowingly. To keep the
same state directory but start with a fresh database, move the old one
aside before the first start, while no recall process runs: rename
`recall.db`, and its `recall.db-wal` and `recall.db-shm` when present, to a
dated name in the same directory, never deleting them:

```
for f in recall.db recall.db-wal recall.db-shm; do
  [ -e "<serve.state_dir>/$f" ] && mv -n -- "<serve.state_dir>/$f" "<serve.state_dir>/$f.aside-<date>"
done
```

Next, write `model_config.yaml` (§2) into the state directory with the hub
ID that `embedder.model_id` gets below, and create `<recall sidecar dir>`:

```
mkdir -p <recall sidecar dir> <serve.state_dir>
echo 'embedding_model: Qwen/Qwen3-Embedding-0.6B' > <serve.state_dir>/model_config.yaml
```

Then fill in `supervisor.yaml` (see [Config file](#config-file)) for the
layout above. Leave `embedder.runtime_lib_dir` and `embedder.device` unset,
set the embedder's dtype and batch arguments (see
[Config file](#config-file) for why), and leave the chunker in its default
`cpu` mode, with its memory and thread caps (see [Config file](#config-file)
and [§5](#5-chunking-sidecar-chunker); size `--threads` to your host).
Step 5 moves it to a GPU:

```yaml
embedder:
  binary: <embedder binary>
  model: <recall sidecar dir>/hub
  model_id: Qwen/Qwen3-Embedding-0.6B
  args: ["--dtype", "float32", "--max-batch-tokens", "8192", "--max-batch-requests", "1"]

chunker:
  binary: <chunker binary>
  model: <recall sidecar dir>/chunker/qwen2.5-7b-instruct-q5_k_m-00001-of-00002.gguf
  args: ["--ctx-size", "16384", "--parallel", "1", "--threads", "8"]
```

### Disk pre-flight

Run the pre-flight before every step. The free space on the filesystem that
holds `<recall sidecar dir>` must be at least:

```
required = 8 GB floor + 0.5 GB projected database + 0.1 GB log cap + the step's own size
         = 8.6 GB + the step's own size
```

The 8 GB floor is
[Requirement B](../architecture/engineering-best-practices.md#requirement-b--pre-flight-disk-check-before-a-long-suite).
The step's own size includes anything it downloads and deletes again. GB
here is 2^30 bytes, the unit `df -h` reports. Read the free space as
`Avail`:

```
df -h <recall sidecar dir>
```

| Step | Step's own size | Required free space |
|------|-----------------|--------------------|
| 1. Embedding model | 1.2 GB | 8.6 + 1.2 = **9.8 GB** |
| 2. GPU attempt and proof | 0 GB (downloads nothing) | 8.6 + 0 = **8.6 GB** |
| 3. CUDA runtime | 2.0 GB: about 1 GB of archives plus about 1 GB of extracted libraries | 8.6 + 2.0 = **10.6 GB** |
| 4. Chunking model | 5.4 GB | 8.6 + 5.4 = **14.0 GB** |
| 5. CUDA chunker, built from source | 5.0 GB: about 1 GB of CUDA archives, about 3 GB of extracted toolkit and about 1 GB of llama.cpp source and build files | 8.6 + 5.0 = **13.6 GB** |
| 5. CUDA chunker, prebuilt | 0.2 GB | 8.6 + 0.2 = **8.8 GB** |

`Avail` already reflects the earlier steps, so each step only adds its own
size. When `Avail` is below the step's requirement, the step does not run:
stop and tell the deployment's owner. No step sweeps `~/.cache/go-build` or
any other owner's cache to make room. Before a step that would take the
filesystem past 70% used (used space plus the step's size, as a share of
the size `df -h` reports), the disk watchdog's alert level, tell the
deployment's owner first.

Record each reading in the rollout notes, never in a tracked
file.

### Footprint and peak

| Item | Size on disk |
|------|--------------|
| Embedding model | about 1.2 GB |
| Chunking model | about 5.4 GB, in two parts |
| CUDA runtime | about 1 GB, only if step 3 fetched it |
| CUDA chunker | about 0.2 GB, only if step 5 installed it |
| Database | about 0.5 GB at 50,000 messages |
| Topics | additional space per owner; see [Topic disk footprint](#topic-disk-footprint) |
| Logs | at most 0.1 GB |

The CUDA runtime's archives (about 1 GB) exist only during step 3, beside the
embedding model and the extracted libraries: about 3.2 GB in all. The peak
added use is therefore the final footprint of the models and runtime: about
**7.6 GB with the CUDA runtime** and about **6.6 GB without**, before
database growth. A source build in step 5 adds about 5 GB on top of that
while it runs and leaves about 0.2 GB.

### Step 1: embedding model

Pre-flight: **9.8 GB** free.

The step is done when the model's `refs/main` exists; it is written last,
only after every file has arrived. Set the variables, then check:

```
model_id=Qwen/Qwen3-Embedding-0.6B
hub=<recall sidecar dir>/hub
repo="$hub/models--$(printf %s "$model_id" | sed 's#/#--#g')"
ls -l "$repo/refs/main"
```

If it is missing, download every file of the model's hub repo at the
current commit into the [hub-cache layout](#hub-cache-layout), then write
`refs/main`. The subshell stops at the first failure, before `refs/main` is
written:

```
(
  set -euo pipefail
  commit=$(curl -fsS "https://huggingface.co/api/models/$model_id/revision/main" \
    | python3 -c 'import json,sys; print(json.load(sys.stdin)["sha"])')
  snap="$repo/snapshots/$commit"
  curl -fsS "https://huggingface.co/api/models/$model_id/revision/$commit" \
    | python3 -c 'import json,sys; print("\n".join(s["rfilename"] for s in json.load(sys.stdin)["siblings"]))' \
    | while IFS= read -r f; do
        mkdir -p "$(dirname "$snap/$f")"
        curl -fsSL --retry 3 -o "$snap/$f" "https://huggingface.co/$model_id/resolve/$commit/$f"
      done
  mkdir -p "$repo/refs"
  printf %s "$commit" > "$repo/refs/main"
)
```

Check the result. `refs/main` holds the 40-character commit with no trailing
newline, and the snapshot holds the model's files:

```
wc -c < "$repo/refs/main"
ls -RA "$repo/snapshots"
```

The first command prints `40`. The second lists every file, dotfiles such
as `.gitattributes` included, under one directory named after the commit;
record that commit in the rollout notes. If a download was
interrupted before `refs/main` was written, remove the partial model by its
exact path and run the step again:

```
rm -rf -- "$repo"
```

### Step 2: GPU attempt and proof

Pre-flight: **8.6 GB** free.

The step is done when the [GPU proof](#gpu-proof) has passed and is recorded.

1. Check that the embedder binary's CUDA libraries resolve on the system
   runtime, and none from a CUDA `compat` directory (see
   [No `compat` directory](#no-compat-directory)):

   ```
   env -i PATH=/usr/local/bin:/usr/bin:/bin ldd -r <embedder binary> | grep -E 'libcudart|libcublas|libcurand|compat|not found'
   ```

   Each of `libcudart.so.12`, `libcublas.so.12`, `libcublasLt.so.12` and
   `libcurand.so.10` must resolve to a path, no line may read `not found`,
   and no path may contain `compat`.
2. Take the "before" readings of the [GPU proof](#gpu-proof) while the
   embedder is not running (before the start below; when running the step
   again, after `recall supervise stop`): run plain `nvidia-smi`, and record
   how many lines `embedder.log` already holds. The log is appended to
   across launches, so the proof reads only the
   lines after this mark (0 when there is no log yet). Run the proof in the
   same shell, or note the value and set `embedder_log_mark` to it again:

   ```
   nvidia-smi
   embedder_log_mark=$(wc -l 2>/dev/null < <log_dir>/embedder.log || echo 0)
   ```
3. Start the supervisor:

   ```
   ~/.local/bin/recall-supervise-start
   ```

   The chunker cannot start yet: its model arrives in step 4. Until then it
   shows `backoff` in status, and serve starts degraded once
   `readiness_bound` expires. That is expected.
4. Wait for the embedder to show `running` in
   `recall status --state-dir <serve.state_dir>`, then run the
   [GPU proof](#gpu-proof).

When the proof passes, record its evidence and go to step 4. When it fails:

- The embedder is `not_started` with a device reason: fix the cause the
  [health check](#health-check) table names. A CUDA runtime does not help.
- The embedder (or the chunker) shows `port_conflict`: another process
  holds its port (see [Port conflicts](#port-conflicts) and
  [Before you start](#before-you-start)). Stop a sidecar you started by
  hand, then run `recall supervise restart <sidecar>`. Never stop or kill a
  process you cannot identify as your own: tell the deployment's owner.
- Status shows a whole GPU (`device GPU-<uuid> (GPU <i>)`, no MIG device)
  and plain `nvidia-smi` shows MIG enabled on that GPU (`Enabled` in the
  upper table's `MIG M.` column) while `nvidia-smi -L` lists no MIG device
  under it: TEI cannot use a MIG-enabled GPU without a MIG device, and
  neither a CUDA runtime nor a rebuild fixes that. Stop and tell the
  deployment's owner.
- The embedder log shows `Starting ... on Cuda`, then `Warming up model`,
  then `DriverError(CUDA_ERROR_INVALID_VALUE, ...)` or
  `DriverError(CUDA_ERROR_OUT_OF_MEMORY, ...)`, and the embedder exits: check
  `embedder.args` first. Without `--dtype float32` and a reduced batch size,
  the flashless GPU build fails its warm-up this way on the system runtime
  and on a fetched 12.8+ runtime alike (see [Config file](#config-file)). Fix `embedder.args`, then run
  `recall supervise stop`, take step 2.2's "before" readings again, and run
  the start command; the supervisor reads its config only at start, so
  `recall supervise restart embedder` does not apply the change. Go to
  step 3 only if the error remains with those arguments.
- Otherwise, the embedder log shows `Using CPU instead` while status shows
  a device (see the [GPU proof](#gpu-proof)), or the embedder exits with a CUDA error,
  or step 2.1 found a library `not found`: go to step 3.

### Step 3: CUDA runtime (only if step 2 failed)

Pre-flight: **10.6 GB** free.

Skip this step when step 2 passed. It fetches a CUDA runtime of version 12.8
or later, without root, into the recall-owned `<recall sidecar dir>/cuda-runtime`.
Only the four libraries the embedder needs are extracted, and the downloaded
archives are deleted. The step is done when that directory holds the four
libraries and the download directory is gone.

Set the variables. `<release>` is a CUDA release of 12.8 or later that has a
`redistrib_<release>.json` manifest at the `base` URL, such as `12.8.1`:

```
rt=<recall sidecar dir>/cuda-runtime
dl=<recall sidecar dir>/cuda-download
release=<release>
base=https://developer.download.nvidia.com/compute/cuda/redist
```

Download the three archives that hold the four libraries:

```
(
  set -euo pipefail
  mkdir -p "$rt" "$dl"
  curl -fsS "$base/redistrib_$release.json" \
    | python3 -c 'import json,sys; d=json.load(sys.stdin); print("\n".join(d[k]["linux-x86_64"]["relative_path"] for k in ("cuda_cudart","libcublas","libcurand")))' \
    | while IFS= read -r p; do
        curl -fsSL --retry 3 -o "$dl/$(basename "$p")" "$base/$p"
      done
)
```

Extract only the four libraries, then delete the archives and the download
directory. The subshell stops at the first failure, so a failed extract
leaves the archives in place; fix the cause and run this block again:

```
(
  set -eu
  tar -xJf "$dl"/cuda_cudart-*.tar.xz -C "$rt" --strip-components=2 --wildcards '*/lib/libcudart.so.12*'
  tar -xJf "$dl"/libcublas-*.tar.xz -C "$rt" --strip-components=2 --wildcards '*/lib/libcublas.so.12*' '*/lib/libcublasLt.so.12*'
  tar -xJf "$dl"/libcurand-*.tar.xz -C "$rt" --strip-components=2 --wildcards '*/lib/libcurand.so.10*'
  rm -- "$dl"/*.tar.xz
  rmdir -- "$dl"
)
```

Check that the directory holds only those libraries (each as its `.so.N`
name and its full version name), no `libcuda.so*` entry, and that the
embedder binary resolves them from there:

```
ls "$rt"
env -i PATH=/usr/local/bin:/usr/bin:/bin LD_LIBRARY_PATH="$rt" ldd -r <embedder binary> | grep -E 'libcudart|libcublas|libcurand|compat|not found'
```

Every one of the four must resolve inside `$rt`, with no `not found` and no
`compat` line. Then set `embedder.runtime_lib_dir` in `supervisor.yaml`:

```yaml
embedder:
  runtime_lib_dir: <recall sidecar dir>/cuda-runtime
```

The supervisor reads its config only at start, so restart it, taking
step 2.2's "before" readings again (both `nvidia-smi` and
`embedder_log_mark`) between the stop and the start, then repeat step 2's
[GPU proof](#gpu-proof):

```
recall supervise stop
nvidia-smi
embedder_log_mark=$(wc -l 2>/dev/null < <log_dir>/embedder.log || echo 0)
~/.local/bin/recall-supervise-start
```

If the proof fails again, stop and tell the deployment's owner: the embedder
binary needs a [rebuild](#rebuilding-the-gpu-embedding-binary), which is
operator-only.

### Step 4: chunking model

Pre-flight: **14.0 GB** free.

Download the chunking model's two split GGUF parts. llama-server loads the
parts directly from the first one; never merge them. Each part is written
under a `.partial` name and renamed when complete, so the step is done when
both parts exist under their own names, and running it again downloads only
what is missing:

```
chunker_dir=<recall sidecar dir>/chunker
gguf_repo=Qwen/Qwen2.5-7B-Instruct-GGUF
(
  set -eu
  mkdir -p "$chunker_dir"
  for part in qwen2.5-7b-instruct-q5_k_m-00001-of-00002.gguf qwen2.5-7b-instruct-q5_k_m-00002-of-00002.gguf; do
    [ -e "$chunker_dir/$part" ] && continue
    curl -fsSL --retry 3 -o "$chunker_dir/$part.partial" "https://huggingface.co/$gguf_repo/resolve/main/$part"
    mv -- "$chunker_dir/$part.partial" "$chunker_dir/$part"
  done
)
ls -l "$chunker_dir"
```

`chunker.model` already names the first part. Record the chunker log's
line count, then launch the chunker. While the supervisor started in step 2
is still running, launch it at once instead of waiting for its next backoff
attempt:

```
chunker_log_mark=$(wc -l 2>/dev/null < <log_dir>/chunker.log || echo 0)
recall supervise restart chunker
```

If the supervisor is stopped (`recall supervise restart` exits 1 with
`no recall supervisor is running`), start it instead; it launches the
chunker with the other children:

```
~/.local/bin/recall-supervise-start
```

The chunker shows `waiting` while the model loads, then `running`. Then
run [§5](#5-chunking-sidecar-chunker)'s checks to confirm it started on the
CPU with its caps.

### Step 5: CUDA chunker (only for a GPU mode)

Skip this step to keep the chunker in `cpu` mode. To run it on a GPU
(`chunker.device_mode` `dedicated` or `shared`, see
[§5](#5-chunking-sidecar-chunker)), `chunker.binary` must be a CUDA build of
llama-server. This step installs one in `<recall sidecar dir>/llama-cuda`:
llama.cpp's prebuilt CUDA archive where it runs on the host, otherwise a
build from source, without root. The step is done when
`<recall sidecar dir>/llama-cuda/llama-server` exists and its libraries
resolve (step 5.3). Set the variables. `<tag>` is a llama.cpp release tag,
such as the CPU build's `b11026` from the README:

```
dst=<recall sidecar dir>/llama-cuda
src=<recall sidecar dir>/chunker-build
tag=<tag>
```

1. **The prebuilt archive.** Pre-flight: **8.8 GB** free. Fetch the
   release's CUDA archive and check whether its libraries resolve on this
   host:

   ```
   mkdir -p "$dst"
   curl -fsSL "https://github.com/ggml-org/llama.cpp/releases/download/$tag/llama-$tag-bin-ubuntu-cuda-12.8-x64.tar.gz" | tar -xz -C "$dst" --strip-components=1
   env -i PATH=/usr/local/bin:/usr/bin:/bin ldd -r "$dst/llama-server" "$dst/libggml-cuda.so" | grep -E 'not found|compat'
   ```

   Nothing printed means it runs here: go to step 5.4. When the only lines
   name a CUDA library (`libcudart.so.12`, `libcublas.so.12` or
   `libcublasLt.so.12`) as `not found`, the archive runs with a CUDA
   runtime directory: go to step 5.3. These archives are built against
   glibc 2.38, so on an older system, such as Ubuntu 22.04 with glibc 2.35,
   lines read `` version `GLIBC_2.38' not found ``. Then remove the
   archive's files and build from source (step 5.2):

   ```
   rm -rf -- "$dst"
   ```

2. **Build from source.** Pre-flight: **13.6 GB** free. The build needs
   `git`, `cmake` 3.18 or later, `ninja`, a C++17 compiler such as gcc 11
   and `patchelf`. Set the source variables. `<release>` is a CUDA release
   of 12.8 or later with a `redistrib_<release>.json` manifest, preferably
   the one step 3 fetched; `<arch>` is the GPU's `compute_cap` without the
   dot (`nvidia-smi --query-gpu=compute_cap --format=csv`), such as `120`
   for Blackwell or `89` for Ada Lovelace:

   ```
   release=<release>
   arch=<arch>
   base=https://developer.download.nvidia.com/compute/cuda/redist
   ```

   Fetch the parts of the CUDA toolkit the build needs into
   `$src/toolkit`, the same way step 3 fetches the runtime, and link
   `lib64` to `lib`, where `nvcc` looks for its libraries:

   ```
   (
     set -euo pipefail
     mkdir -p "$src/toolkit" "$src/download"
     curl -fsS "$base/redistrib_$release.json" \
       | python3 -c 'import json,sys; d=json.load(sys.stdin); print("\n".join(d[k]["linux-x86_64"]["relative_path"] for k in ("cuda_nvcc","cuda_cudart","cuda_cccl","libcublas","cuda_profiler_api","cuda_nvrtc")))' \
       | while IFS= read -r p; do
           curl -fsSL --retry 3 -o "$src/download/$(basename "$p")" "$base/$p"
         done
     for a in "$src"/download/*.tar.xz; do
       tar -xJf "$a" -C "$src/toolkit" --strip-components=1
     done
     ln -sfn lib "$src/toolkit/lib64"
     rm -- "$src"/download/*.tar.xz
     rmdir -- "$src/download"
   )
   ```

   Build llama-server at the release tag. On a host that is already
   serving, keep the build at low priority with a modest job count:

   ```
   (
     set -eu
     git clone --depth 1 --branch "$tag" https://github.com/ggml-org/llama.cpp "$src/llama.cpp"
     cmake -S "$src/llama.cpp" -B "$src/build" -G Ninja -DCMAKE_BUILD_TYPE=Release \
       -DGGML_CUDA=ON -DCMAKE_CUDA_ARCHITECTURES="$arch" \
       -DCMAKE_CUDA_COMPILER="$src/toolkit/bin/nvcc" -DCUDAToolkit_ROOT="$src/toolkit" \
       -DLLAMA_CURL=OFF -DGGML_NATIVE=OFF -DLLAMA_BUILD_TESTS=OFF -DLLAMA_BUILD_EXAMPLES=OFF
     nice -n 19 ninja -C "$src/build" -j 4 llama-server
   )
   ```

   Copy the build's `bin` directory to `$dst` and point each binary's
   library search path at its own directory: the build's points into the
   build tree. Then delete the toolkit, source and build:

   ```
   (
     set -eu
     mkdir -p "$dst"
     cp -a "$src/build/bin/." "$dst/"
     for f in "$dst"/llama-server "$dst"/*.so*; do
       [ -L "$f" ] || patchelf --set-rpath '$ORIGIN' "$f"
     done
     rm -rf -- "$src"
   )
   ```

   If a block fails, fix the cause, run `rm -rf -- "$src"`, and start
   this part again.
3. **Check the libraries.** At run time the CUDA build needs
   `libcudart.so.12`, `libcublas.so.12` and `libcublasLt.so.12`. Check that
   they resolve on the system runtime, with nothing printed:

   ```
   env -i PATH=/usr/local/bin:/usr/bin:/bin ldd -r "$dst/llama-server" "$dst/libggml-cuda.so" | grep -E 'not found|compat'
   ```

   If they do not, use a CUDA runtime directory of 12.8 or later, such as
   step 3's `<recall sidecar dir>/cuda-runtime` (it holds all three), and
   check again with it:

   ```
   env -i PATH=/usr/local/bin:/usr/bin:/bin LD_LIBRARY_PATH=<recall sidecar dir>/cuda-runtime ldd -r "$dst/llama-server" "$dst/libggml-cuda.so" | grep -E 'not found|compat'
   ```

   Then set `chunker.runtime_lib_dir` to that directory below. Never use a
   `compat` directory (see [No `compat` directory](#no-compat-directory)).
4. **Configure and start.** A first install from the README skips this
   part: its step 5 sets these chunker keys as it writes the whole
   `supervisor.yaml`, and its step 7 starts the supervisor for the first
   time. Otherwise point `chunker.binary` at the CUDA build, set the mode,
   and remove any device flag from `chunker.args` (see
   [Config file](#config-file)):

   ```yaml
   chunker:
     binary: <recall sidecar dir>/llama-cuda/llama-server
     model: <recall sidecar dir>/chunker/qwen2.5-7b-instruct-q5_k_m-00001-of-00002.gguf
     device_mode: dedicated            # or shared on a host with one GPU
     # runtime_lib_dir: <recall sidecar dir>/cuda-runtime   # only if step 5.3 needed it
     args: ["--ctx-size", "16384", "--parallel", "1", "--threads", "8"]
   ```

   For `shared` on a 24 GB device, also set the embedder's
   `--max-batch-tokens` to 4096 (see [§5](#5-chunking-sidecar-chunker)).

   The supervisor reads its config only at start. Stop it, take the
   "before" reading of the device's memory while the chunker is not
   running, and start it again:

   ```
   recall supervise stop
   nvidia-smi
   ~/.local/bin/recall-supervise-start
   ```

   Wait for the chunker to show `running`, then run
   [§5](#5-chunking-sidecar-chunker)'s checks 1 to 3 and the
   [chunker GPU proof](#chunker-gpu-proof). A `not_started` chunker names
   its reason in status (see [Health check](#health-check)).

The CUDA build also runs in `cpu` mode, with `--n-gpu-layers 0` and every
CUDA device hidden, as long as its CUDA libraries resolve. To move the
chunker back to the CPU, remove `chunker.device_mode` (or set it to `cpu`)
and restart the supervisor.

### GPU proof

The GPU proof shows that the embedder serves from the GPU device the
supervisor picked. Record all three checks as evidence in the rollout notes
(device UUIDs and readings never go into a tracked file). All
three must pass. A chunker in a GPU mode has its own
[chunker GPU proof](#chunker-gpu-proof).

1. **The embedder log names CUDA.** The embedder's log (`embedder.log`, see
   [Logs](#logs)) is appended to across launches, so earlier launches' lines
   stay in it. Read only the lines written after `embedder_log_mark`, the
   line count recorded with the "before" reading (step 2.2). If the log has
   rotated since then (it now holds fewer lines than the mark), the launch's
   lines moved to the rotated files, `embedder.log.1` to `embedder.log.3`
   (see [Logs](#logs)). The command then reads all four files together,
   oldest first, from the last `Args {` line on: TEI writes one at the start
   of every launch.

   ```
   if [ "$(wc -l < <log_dir>/embedder.log)" -lt "$embedder_log_mark" ]; then cat <log_dir>/embedder.log.3 <log_dir>/embedder.log.2 <log_dir>/embedder.log.1 <log_dir>/embedder.log 2>/dev/null | tac | sed '/Args {/q' | tac; else tail -n +"$((embedder_log_mark + 1))" <log_dir>/embedder.log; fi \
     | grep -E 'Starting .* on Cuda|on Cpu|Could not find a compatible CUDA device|Using CPU instead'
   ```

   Exactly one line may appear, TEI's `Starting ... on Cuda` line. No
   `on Cuda` line means the launch did not get that far; more than one means
   the embedder was launched more than once since the mark, so check its
   restarts in status and `supervisor.log` before taking the proof again.
   The line ends in `Cuda(CudaDevice(DeviceId(<n>)))`. `<n>` is TEI's own
   handle for the device it opened, not a GPU or MIG index: the embedder sees
   only the one device the supervisor chose, so the line can read
   `DeviceId(1)` while status shows `GPU 0, MIG device 0`. Identify the
   device from status, as in check 2, never from this number.

   The `on Cuda` line alone is not a pass: TEI logs it before it warms up
   the model, and warm-up can still fail on the GPU. The same lines after
   the mark must then show `Warming up model` and `Ready`, with no
   `Error`, `DriverError` or `CUDA_ERROR` line, and the embedder must stay
   `running` in status. A warm-up error after the `on Cuda` line means
   **the proof failed** (see [step 2](#step-2-gpu-attempt-and-proof)'s
   failure cases). These lines are normal and not failures: `Downloading <file>` for files TEI reads from
   the hub cache, `Could not find a Sentence Transformers config`, and a
   warning that input longer than the maximum length is truncated.

   TEI's GPU build falls back to the CPU on its own when it finds no usable CUDA device, for example a GPU with MIG
   enabled but no MIG device: it logs `Could not find a compatible CUDA
   device on host` and then `Using CPU instead`, and keeps serving. The
   supervisor cannot see that from outside the process, so either line means
   **the proof failed**, even though status shows the embedder `running`.
2. **The selected device's used memory rises.** Find the device the
   embedder was launched on in status: the embedder's `DETAIL`
   `device <uuid> (GPU <i>, MIG device <j>)`, or in
   `recall status --state-dir <serve.state_dir> --json` the embedder's
   `device` object (`uuid`, `gpu_index`, `mig_device_index`). Confirm with
   `nvidia-smi -L` that this UUID is listed as `MIG ... Device <j>` under
   `GPU <i>`. Then run plain `nvidia-smi`:

   ```
   nvidia-smi
   ```

   In its "MIG devices" table, read the row whose `GPU` column is `<i>` and
   whose `MIG Dev` column is `<j>`. Its used `Memory-Usage` must have risen,
   by roughly the model's size (about 1.2 GB) or more, compared with the
   reading taken before the embedder started. For a whole GPU (no `mig_device_index`)
   read GPU `<i>`'s `Memory-Usage` in the upper table instead.

   These `nvidia-smi` forms do not work in a pod that exposes the GPU as MIG
   devices, so the proof never uses them: `nvidia-smi --query-compute-apps`
   (it returns `[Insufficient Permissions]`), `--query-gpu=memory.used`,
   `-q -d MEMORY` and `-i <MIG-UUID>`.
3. **A test embed returns a 1024-dimensional vector.** This prints `1024`:

   ```
   curl -fsS http://127.0.0.1:<embedder.port>/embed -H 'Content-Type: application/json' -d '{"inputs":"recall GPU proof"}' \
     | python3 -c 'import json,sys; print(len(json.load(sys.stdin)[0]))'
   ```

#### After a pod resume

After a [pod resume](#pod-resume) the embedder was launched at boot, before
any "before" reading could be taken, so take the proof against its current
launch:

- **The log.** TEI writes one `Args {` line at the start of every launch,
  so check 1 reads the current launch's lines from the last `Args {` line
  on, instead of from a mark. The command reads `embedder.log.3`,
  `embedder.log.2`, `embedder.log.1` and `embedder.log` together, oldest
  first, so it also finds the launch after the log rotated:

  ```
  cat <log_dir>/embedder.log.3 <log_dir>/embedder.log.2 <log_dir>/embedder.log.1 <log_dir>/embedder.log 2>/dev/null | tac | sed '/Args {/q' | tac \
    | grep -E 'Args \{|Starting .* on Cuda|on Cpu|Could not find a compatible CUDA device|Using CPU instead'
  ```

  The first line printed must be the `Args {` line. Its timestamp must be
  after the resume and just after the last `embedder: launched pid <pid>`
  line in `supervisor.log`, whose `<pid>` is the embedder's current PID
  (see [Supervised state directory](#supervised-state-directory)). Judge
  the lines after it, and the launch's warm-up and `Ready` lines (run the
  command without the `grep` to see them), as check 1 does.
- **The device's memory.** With no reading from before the launch, the
  device's used memory in plain `nvidia-smi` must be at least roughly the
  model's size (about 1.2 GB), well above an idle device's: the MIG
  device's row in the "MIG devices" table, or for a whole GPU, its
  `Memory-Usage` in the upper table.
- **The test embed** is check 3, unchanged.

#### Chunker GPU proof

In the `dedicated` and `shared` modes, the chunker GPU proof shows that
the chunker serves from the device the supervisor picked. Record its
evidence as for the embedder's proof. It needs a plain `nvidia-smi`
reading taken while the chunker was not running (step 5.4 takes it), except
where noted after the checks.
llama-server may print no CUDA or offload line at its default log level,
so the proof never reads `chunker.log`: it reads the device from status
and `nvidia-smi`. All four checks must pass.

1. **Status names the device.** The chunker is `running`, with `DETAIL`
   `device <uuid> (GPU <i>[, MIG device <j>])`; in
   `recall status --state-dir <serve.state_dir> --json`, its `device_mode`
   and `device` object (`uuid`, `gpu_index`, `mig_device_index`). Confirm
   with `nvidia-smi -L` that this UUID is listed there. In `shared` mode it
   is the embedder's device. In `dedicated` mode it is not the embedder's
   device, not the GPU the embedder's MIG device belongs to, and not a MIG
   device of the GPU the embedder runs on whole.
2. **A `llama-server` process uses the device.** Run plain `nvidia-smi`:

   ```
   nvidia-smi
   ```

   Its "Processes" table lists a `llama-server` process on GPU `<i>`, using
   roughly 6 GB with the caps in [Config file](#config-file). For a MIG
   device, the process's `GI ID` is the one the "MIG devices" table shows
   for GPU `<i>` and `MIG Dev` `<j>`. That device's used `Memory-Usage` (its
   row in the "MIG devices" table, or for a whole GPU its row in the upper
   table) has risen since the "before" reading by roughly those 6 GB in
   `dedicated` mode, and in `shared` mode by the chunker's and the
   embedder's together: about 9 GB at rest, and up to about 14 GB at the
   embedder's peak with `--max-batch-tokens 4096` (see
   [§5](#5-chunking-sidecar-chunker)).
3. **A completion runs.** A short warm-up request prints a number greater
   than 0, the tokens it generated, and the chunker stays `running`:

   ```
   curl -fsS http://127.0.0.1:<chunker.port>/completion -H 'Content-Type: application/json' -d '{"prompt":"recall GPU proof","n_predict":8}' \
     | python3 -c 'import json,sys; print(json.load(sys.stdin)["tokens_predicted"])'
   ```

4. **The caps hold.** `GET /props` prints `16384 1`
   ([§5](#5-chunking-sidecar-chunker)'s check 3).

With no "before" reading, after a [pod resume](#pod-resume) or a first
install from the README, check 2's device must use at least roughly 6 GB
for the chunker, about 9 GB at rest with the embedder in `shared` mode;
the other checks are unchanged.

### Provisioning rules

#### Device rule

- At every embedder launch, the supervisor runs `nvidia-smi -L` and picks the
  first MIG device it lists, or its first GPU when it lists no MIG device.
- `embedder.device` overrides the pick with one GPU or MIG UUID. The override
  is used only when `nvidia-smi -L` lists it.
- An override `nvidia-smi -L` does not list, or a listing with no device,
  leaves the embedder `not_started` with the reason in status (see the
  [health check](#health-check) table). The supervisor never moves the
  embedder to another device. It checks again at each relaunch attempt,
  under the restart backoff, and serve starts degraded once
  `readiness_bound` expires.
- The supervisor never runs a CPU build of the embedder and never falls back
  to the CPU. TEI's own CPU fallback inside its process is caught by the
  [GPU proof](#gpu-proof).
- The chunker follows `chunker.device_mode`. In `cpu` mode no listing is
  taken. In the GPU modes, at every chunker launch the supervisor runs
  `nvidia-smi -L` once and first works out the embedder's pick from that
  listing by the rule above; when that fails, the chunker is held back with
  the embedder's reason.
  - `shared`: the chunker gets the embedder's pick.
  - `dedicated` with `chunker.device` set: that device, only if the
    listing names it and it does not overlap the embedder's pick.
  - `dedicated` without `chunker.device`: the first device that does not
    overlap the embedder's pick, taking the MIG devices in listing order,
    then the whole GPUs that have no MIG device. A GPU with MIG devices is
    never picked whole.

  Two devices overlap when they are the same device, or one is a MIG
  device of the other. Two MIG devices of one GPU do not overlap, so
  `dedicated` works on a host with two MIG devices of one GPU. A chunker
  that cannot be placed is `not_started` with the reason in status (see the
  [health check](#health-check) table), checked again at each relaunch
  attempt under the restart backoff, and never moved to the CPU or, in
  `dedicated` mode, to the embedder's device.
- No device UUID is written anywhere but your own `supervisor.yaml`, and
  only when you set an override.

#### CUDA runtime fallback

The embedder binary runs first on the system's CUDA runtime (step 2). A
warm-up CUDA error after the `on Cuda` line is checked against
`embedder.args` first (see [step 2](#step-2-gpu-attempt-and-proof)). Only
if the failure remains does step 3 fetch a CUDA runtime of 12.8 or later into a
recall-owned directory, with only its four libraries (`libcudart.so.12`,
`libcublas.so.12`, `libcublasLt.so.12`, `libcurand.so.10`) and no archives
left behind. `embedder.runtime_lib_dir` then points the embedder at it. The
supervisor never fetches anything. If the fetched runtime fails too, the
binary is rebuilt on another machine, an
[operator-only step](#rebuilding-the-gpu-embedding-binary).

#### No `compat` directory

No child's library search path ever includes a CUDA `compat` directory. A
`compat` directory holds a forward-compatibility `libcuda` that overrides the
host driver's own and breaks GPU start-up when the two do not match. The
supervisor gives only the sidecars a library search path, and only their
own `runtime_lib_dir` (`embedder.runtime_lib_dir`,
`chunker.runtime_lib_dir`); it refuses either when it directly holds a
`libcuda.so*` entry (see [Refusal](#refusal)). Never point a
`runtime_lib_dir` at a `compat` directory and never copy `libcuda.so*` into
it.

#### Model identity

- `embedding_model` in `model_config.yaml` equals `embedder.model_id` in
  `supervisor.yaml`: the embedding model's hub ID, such as
  `Qwen/Qwen3-Embedding-0.6B`, never a filesystem path.
- The supervisor passes `embedder.model_id` as the embedder's `--model-id`,
  and the embedder reports that value verbatim as `model_id` on `/info`. Its
  identity therefore stays the same wherever the hub cache sits.
- serve compares `embedding_model` with the reported identity byte for byte
  at start. A degraded start skips that compare, so the
  [post-provisioning health check](#post-provisioning-check) compares them
  too.

#### Hub-cache layout

`embedder.model` is a hub cache root, passed to the embedder as
`--huggingface-hub-cache`. For a model with hub ID `<org>/<name>` it holds:

- `models--<org>--<name>/refs/main`: exactly the commit hash the model was
  fetched at, with no trailing newline (the embedder uses the file's content
  verbatim);
- `models--<org>--<name>/snapshots/<commit>/`: every file in the model's hub
  repo at that commit, subdirectories included.

The embedder takes every file from the cache. At each start it also asks for
`sentence_bert_config.json` and other `sentence_*_config.json` files the
model does not ship; with the hub endpoint closed (see
[Child environments](#child-environments)), those lookups fail locally and
download nothing. Never write a stub `sentence_*_config.json` into the cache
to silence them: the embedder takes `max_seq_length` from such a file, so a
stub would silently cap the length of embedded text.

### After provisioning

Run the [post-provisioning health check](#post-provisioning-check): all three
children running, the embedder's identity equal to `model_config.yaml`, and
free space against the floor. Then run the [drain run](#drain-run), before any
Slack connector is enabled. At its full size it needs **9.81 GB** free; it
has its own [pre-flight](#pre-flight).

---

## Drain run

The drain run measures how fast `recall serve` works through a large backlog
against the live sidecars. A seeded generator writes 50,000 messages over 50
conversations into a test state directory. A test `recall serve` then embeds
and chunks them while the driver times both queues.

- **Embed drain:** the hard target. Every message must be embedded within
  24 hours of the run's start.
- **Chunk drain:** measured only. If it takes longer than 24 hours, file a
  follow-up; the run has not failed.

### When and where

Run it once, right after [provisioning](#provisioning), and before any
Slack connector is enabled.

The run never touches production:

- **State directory:** a new, test-owned directory. The path must not exist
  yet, its parent must exist, and it must not be, contain or sit inside the
  production state directory (§1). The driver creates it and removes that
  exact path when the run ends. Put the parent on the same filesystem as the
  production state directory: that is the disk the free-space floor
  protects.
- **MCP port:** the test serve gets its own free loopback port. Never use
  `7318` or `serve.mcp_port`; the driver refuses both.
- **Sidecars:** the test serve uses the running embedder and chunker. The
  production serve keeps running and is not touched.

### Pre-flight

Before it creates anything, the driver reads the free space on the
filesystem that holds the state directory's parent. It needs:

| Term | Size |
|------|------|
| Free-space floor ([Requirement B](../architecture/engineering-best-practices.md#requirement-b--pre-flight-disk-check-before-a-long-suite)) | 8 GB |
| Projected production database | 0.5 GB |
| Log cap | 0.1 GB |
| Test database | See the formula below |

The test database (database file plus write-ahead log) grows in vec0 blocks:
each conversation reserves a 4 MiB block per 1,024 rows, for item and chunk
embeddings each. The driver projects it as:

```
test database = 48 MiB
                + 8 KiB x messages
                + 2 x 4 MiB x 2 x sum over conversations of ceil(n / 1,024)
```

`n` is a conversation's message count, and the first `2` is the write-ahead
log factor. Messages are split evenly over the conversations.

At the full size of 50,000 messages over 50 conversations the test database
is 1.21 GB, so the run needs **9.81 GB free**. GB here is 2^30 bytes, the unit
`df -h` reports.

The projection is deliberately conservative. It is calibrated so that no
measured small run (up to 2,400 messages) used more than it projects. The
live run records the real size as `test_db_bytes_at_end` next to the
projection in `pre-flight`.

Check before you start:

```
df -h <parent of the test state directory>
```

Work out the projected use: the used space `df -h` reports plus 1.21 GB for
the test database, as a percentage of the filesystem's size. If that is above
70%, the disk watchdog's alert level, tell the deployment's owner before you
start. The driver only warns about it once it is running: it reports the same
projected use and, above 70%, prints a warning but still runs.

**`pending: disk`.** When free space is below the requirement, the driver
prints the verdict and one `pending: disk` line, creates nothing and exits
`3`:

```
verdict: pending: disk
pending: disk: free <X.XX> GB (<bytes>) on <dir>; required 9.81 GB (<bytes>) = floor 8.00 GB + projected database 0.50 GB + log cap 0.10 GB + test database 1.21 GB
```

Record the run as pending in the rollout notes, with that line, and tell the
deployment's owner. Run it again once the space is there.

### Run

Build the driver first, from the root of a recall checkout. Put the binary in
a directory outside the checkout: an untracked file inside it marks the next
install dirty.

```
go build -o <dir outside the checkout>/drainrun ./test/perf/cmd/drainrun
```

Run that binary, not `go run`. `go run` exits `1` whenever the program exits
non-zero, so exit codes `3`, `4` and `5` are never seen. It also does not
forward SIGTERM to the driver, so the driver cannot tear down.

The run can take up to 24 hours. Start it inside `tmux`, or in the background
with `nohup … &`, so it outlives your login. Replace the placeholder values
from your `supervisor.yaml`:

```
<dir outside the checkout>/drainrun \
  -recall-bin <path to the installed recall binary> \
  -state-dir <new test state directory> \
  -mcp-port <free port, not 7318 or serve.mcp_port> \
  -tei-endpoint http://127.0.0.1:<embedder.port> \
  -llm-endpoint http://127.0.0.1:<chunker.port> \
  -embedding-model-id <embedder.model_id>
```

| Flag | Default | Meaning |
|------|---------|---------|
| `-recall-bin` | Required | The `recall` binary the test serve runs |
| `-state-dir` | Required | Test state directory to create; removed afterwards |
| `-mcp-port` | Required | The test serve's MCP port |
| `-tei-endpoint` | Required | Embedding sidecar, loopback URL on `embedder.port` |
| `-llm-endpoint` | Required | Chunking sidecar, loopback URL on `chunker.port` |
| `-embedding-model-id` | Required | `embedder.model_id`; the embedder's `/info` must report this ID |
| `-seed` | `1` | Backlog seed. The same seed gives the same backlog |
| `-messages` | `50000` | Backlog message count |
| `-conversations` | `50` | Backlog conversation count |
| `-timeout` | `24h` | Drain timeout, from the run's start |
| `-poll-interval` | `5s` | Queue poll period, which is the timing resolution |
| `-progress-every` | `10m` | Progress line period; negative turns progress off |

The driver checks that the embedder reports `-embedding-model-id` and that the
chunker's `/health` is ok, then creates the state directory, generates the
backlog and starts the test serve. The run's clock starts when the test serve
starts.

Progress goes to stderr, one `drainrun:` line at a time. Two early lines name
what the run owns. Note them; they are what you need if the driver is killed:

```
drainrun: generating the backlog into <test state directory>
drainrun: test serve started: pid <serve PID>, MCP port <port>
```

To stop a run early, press Ctrl-C, or run `kill <driver PID>` when it runs in
the background. SIGINT, SIGTERM and SIGHUP all stop it the same way, so
closing the terminal does too: the driver stops the test serve, removes the
state directory, prints the summary and exits `5`.

When the run is over, remove the driver binary by its exact path:

```
rm -- <dir outside the checkout>/drainrun
```

### Exit codes

| Code | Meaning |
|------|---------|
| `0` | Both drains completed |
| `1` | Refused (bad input, production port or directory, port in use, sidecar check) or failed, including a failed teardown |
| `2` | Bad flags |
| `3` | `pending: disk`; nothing was created |
| `4` | The timeout passed before both drains completed |
| `5` | Interrupted (SIGINT, SIGTERM or SIGHUP) |

### Reading and recording the summary

At the end the driver prints a `key: value` summary on stdout. It writes no
results file. Paste the whole summary into the rollout notes.
Live results (timings, counts, free space, paths) never go into a tracked
file.

| Key | What it records |
|-----|-----------------|
| `verdict` | `completed`, `pending: disk`, `timeout`, `interrupted` or `failed` |
| `pre-flight`, `watchdog` | The free-space arithmetic and the projected use against 70% |
| `state_dir`, `mcp_port`, `serve_pid` | What the run owned |
| `seed`, `messages`, `conversations`, `digest` | The backlog; the same seed and sizes give the same digest |
| `pending_at_start`, `generation_time` | Queue rows at the start and how long generation took |
| `run_start` | The run's start, UTC |
| `embed_drain` | `complete after <duration>` or `incomplete`, with embed rows done, failed and remaining |
| `chunk_drain` | The same for chunk rows, then summary rows |
| `items`, `chunks` | Final counts, with item embeddings, summaries and chunk embeddings |
| `test_db_bytes_at_end` | The test database's real size, to compare with the projected test database in `pre-flight` |
| `free_before`, `free_at_end`, `free_after` | Free space at the pre-flight, when the drains ended and after teardown |
| `state_dir_removed` | `true` once the state directory is gone |

How to read it against the targets:

- The embed target is met only when both hold: `embed_drain: complete after
  <duration>` is under 24 hours, and the same line shows `failed 0`, so the
  item embeddings in `items` equal the messages. The driver counts failed
  rows as finished, so a complete drain can still have failed rows.
- Exit `4` with `embed_drain` complete (`failed 0`) and `chunk_drain:
  incomplete`: the embed target is met. File a follow-up for the chunk drain.
- `embed_drain: incomplete` at the timeout, or any failed embed rows: the
  embed target is missed.
- Record the failed chunk and summary rows from `chunk_drain` too, even when
  the chunk drain completed. The reasons, and any messages left unchunked,
  are in the [worker lines](#chunk-and-summary-worker-log-lines) of the
  test serve's log, `<test state directory>/.drainrun/serve.log`. The
  driver removes it at teardown, so copy the `recall chunk worker:` and
  `recall summary worker:` lines out while the run is going.

### Recovery after a killed driver

A driver killed with SIGKILL cannot tear down. Its test serve keeps running
and the state directory stays. The same applies after exit `1` with
`state_dir_removed: false`. Clean up with the PID and path the driver printed
at the start, and nothing else:

1. Confirm the PID is the test serve. The command line must be
   `<recall binary> --state-dir <test state directory> serve --mcp-port <port>`:

   ```
   ps -o pid,args -p <serve PID>
   ```

2. Stop that exact PID, then confirm it is gone. The serve drains for up to
   30 seconds:

   ```
   kill <serve PID>
   ps -p <serve PID>
   ```

3. Remove that exact directory. The test serve's log is
   `.drainrun/serve.log` inside it, if you need it first:

   ```
   rm -rf -- <test state directory>
   ```

If no `test serve started` line was printed, no serve was started. Only
step 3 applies. Never stop processes by name or pattern: the production serve
is a `recall serve` too.

---

## 6. Starting `recall serve`

`recall serve` runs either under the supervisor, which launches it with the
state directory and port from `supervisor.yaml` (see [Supervisor](#supervisor)),
or in the foreground with the command below. A new install, the Slack
connector included, runs it under the supervisor.

```
recall serve [--state-dir <path>] [--mcp-port <port>] [--log-level <level>]
```

| Flag | Default | Notes |
|------|---------|-------|
| `--state-dir` | See §1 | Overrides `RECALL_STATE_DIR` |
| `--mcp-port` | `7318` | MCP Streamable HTTP surface port (loopback only; bind host is hard-coded to `127.0.0.1`) |
| `--log-level` | `info` | Accepted for interface stability; structured logger wired in a later task |

The MCP surface binds `127.0.0.1:<--mcp-port>`. No flag, config file, or
environment variable can move it off the loopback interface.

On startup:

1. `connectors.yaml` is validated, before anything is written. An invalid
   file, or a missing one while the database holds instance data, stops serve
   here (see [Invalid or missing file](#invalid-or-missing-file)).
2. `topics.yaml` is read, before the embedder is contacted and before
   anything is written. An invalid file stops serve here (see
   [`topics.yaml`](#3g-topicsyaml)); with both this and step 1 failing,
   serve prints step 1's line.
3. `model_config.yaml` is read and the embedder is probed (see
   [Four startup-refusal cases](#four-startup-refusal-cases)).
4. The database is opened. When `connectors.yaml` declares an instance, the
   state directory is marked a
   [connector deployment](#a-connector-deployment-is-permanent), and the
   [secrets file](#3c-secrets-file-and-admin) is read. A `rejected` or
   `insecure` admin secret writes one `recall serve:` line to stderr and
   serve runs on with admin disabled.
5. The active model ID is initialized on a fresh state directory. Otherwise
   `model_config.yaml` is compared with it: a changed model starts or resumes
   an upgrade, and an unfinished upgrade whose `model_config.yaml` names the
   active model again is cancelled (see the
   [upgrade runbook](upgrade-and-availability.md#rolling-back-a-model-upgrade)).
6. One cycle loop starts for each enabled connector instance, and logs
   `recall serve: connector instance "<name>" (<kind>) started: cycle interval <interval>`.
7. The MCP surface (`127.0.0.1:7318`) becomes ready.

Serve reads `connectors.yaml`, `topics.yaml` and the admin secret only here;
see [The restart rule](#the-restart-rule),
[Changing a cap](#changing-a-cap) and
[When a change takes effect](#when-a-change-takes-effect). A Slack connector
instance reads its token from the secrets file afresh each time it
authenticates.

`RECALL_CONNECTOR_BASE_URL` is a test seam: leave it unset. When set, it must
be a loopback `http` URL with an IP host, such as `http://127.0.0.1:<port>/api/`;
any other value stops serve before step 1 with:

```
RECALL_CONNECTOR_BASE_URL must be unset or a loopback http URL such as http://127.0.0.1:<port>/api/ (it is a test seam, never set in production); unset it and start again
```

Shutdown is graceful on `SIGINT` or `SIGTERM`: the process stops accepting,
drains in-flight requests, stops background workers, and closes the store. A
second signal or a 30-second drain timeout forces an exit; after a second
signal, serve still gives any running upgrade the rest of the same 30-second
grace to stop before it closes the store.

**Fault containment.** A panic while serving one MCP tool call fails only that
call — the caller gets the generic
[internal-error tool result](../reference/mcp.md#internal-errors) — and
the process keeps running. The panic value and stack go to `recall serve`'s
stderr as one entry:

```
recall mcp: recovered panic in tool <tool>: <panic value>
<goroutine stack>
```

A panic in the recorder that writes a rejected call's
[`invocation_log` row](#the-invocation-log--evidence-contract) does not fail
the call: that row is dropped, the request proceeds, and the entry reads:

```
recall mcp: recovered panic in rejection recorder (class <class>, tool "<tool>"): <panic value>
<goroutine stack>
```

A panicking availability probe is contained the same way (see
[Status is always responsive](upgrade-and-availability.md#status-is-always-responsive)).
A panic while building or running one connector instance is contained to it:
serve attempts to record `internal` health and retries with bounded exponential
backoff while other instances keep running. It logs one initial stack per
instance for the scheduler's lifetime, then counted summaries at most once
a minute; the [retry and health rules](../architecture/ingester.md#isolation-and-restart)
describe the cap and resets. A panic anywhere else — startup and `model_config.yaml` checks,
the ingest and background workers, the upgrade engine — deliberately crashes
the process with Go's panic trace on stderr and a non-zero exit.

### Test seams

The variables below, like `RECALL_CONNECTOR_BASE_URL` above, exist for tests
only: operators leave them unset. Each one is unset by default, and unset
changes nothing. Each takes effect only with the setting its row names.

| Variable | Applies with | Value | Purpose |
|----------|--------------|-------|---------|
| `RECALL_FAKE_MODEL_ID` | `RECALL_EMBEDDER=fake` | Non-empty string | Overrides the model ID reported by the fake's probe. |
| `RECALL_FAKE_PROBE_DIM` | `RECALL_EMBEDDER=fake` | Positive integer; malformed or non-positive counts as unset | Overrides the probe's dimension to exercise dimension checks. |
| `RECALL_FAKE_REFUSE_PROBE` | `RECALL_EMBEDDER=fake` | `1` | Makes the probe report the backend unavailable. |
| `RECALL_FAKE_FAIL_AFTER_PROBE` | `RECALL_EMBEDDER=fake` | `1` | Makes every embedding call fail as unavailable; no earlier probe is required. |
| `RECALL_FAKE_SLOW_MS` | `RECALL_EMBEDDER=fake` | Positive integer milliseconds; other values leave calls unthrottled | Delays each embed call. |
| `RECALL_FAKE_PAUSE_AFTER_N` | `RECALL_EMBEDDER=fake` | Positive integer call count | Pauses subsequent embed calls until the unblock file exists or the context ends. Requires `RECALL_FAKE_UNBLOCK_FILE`. |
| `RECALL_FAKE_UNBLOCK_FILE` | `RECALL_EMBEDDER=fake` with the pause armed | File path | Releases paused embed calls when the file exists. |
| `RECALL_FAKE_PAUSE_IGNORES_CANCEL` | `RECALL_EMBEDDER=fake` with the pause armed | `1` | Keeps an already paused call held through cancellation until the unblock file exists. |
| `RECALL_FAKE_PAUSED_FILE` | `RECALL_EMBEDDER=fake` with the pause armed | File path | Creates an empty observable marker when a call enters the pause. |
| `RECALL_FAKE_CALL_LOG_FILE` | `RECALL_EMBEDDER=fake` | File path | Appends successful embed inputs, with the no-truncation marker when applicable. Contains input text; use only test-owned placeholder data. |
| `RECALL_FAKE_BASIS_SEED` | `RECALL_EMBEDDER=fake` | Unsigned 64-bit integer, decimal or `0x` hexadecimal; malformed counts as unset | Overrides the concept-vector basis seed for distinct test vector spaces. |
| `RECALL_FAKE_INPUT_BYTE_LIMIT` | `RECALL_EMBEDDER=fake` | Positive integer, in bytes; a malformed or non-positive value counts as unset | Refuses whole any embed call that forbids truncation and holds an input longer than this, as TEI refuses an over-limit input. Calls that allow truncation are never refused. |
| `RECALL_FAKE_REFUSE_MARKER` | `RECALL_EMBEDDER=fake` | Non-empty substring | Refuses whole any embed call holding an input that contains it. |
| `RECALL_FAKE_CHARGED_FAILURE_MARKER` | `RECALL_EMBEDDER=fake` | Non-empty substring | Fails any embed call holding an input that contains it, as a malformed embedder answer. |
| `RECALL_FAKE_INJECTION_RELEASE_FILE` | `RECALL_EMBEDDER=fake` | File path | Once a file exists at this path, both markers stop for good and marked inputs embed normally. |
| `RECALL_EMBED_GATE_LOG` | `recall serve`, any embedder tier | File path | Serve appends one line to this file for each embed batch its embedder gate admitted, written when the batch's embed call returns, and one for each embedding stretch's start or end. A path that cannot be written gets no lines, and serve runs as normal. It changes nothing else. The supervisor never passes it to serve. |
| `RECALL_TOPIC_TX_LOG` | `recall serve` and every `recall` command that writes Topics | File path; empty counts as unset | Each process appends one compact JSON line to this file for every Topic write transaction it runs (a rolled-back one and a batch's early attempt included): the transaction's kind, its begin and end times, its rows per table class, its statements, and its write-lock hold. A line holds no key, alias, value, owner or cursor text. The file is created when missing (mode 0600), always appended to and never truncated, and each process reads the variable once, when it opens the store. A path that cannot be opened or written gets one line on that process's stderr naming the variable, and no record of that process after the failure; the Topic transaction itself is unaffected. The supervisor never passes it to serve. |
| `RECALL_TOPIC_WRITE_CONTROL_DIR` | Selected test-owned `recall serve` or Topic-writing child | Directory path; empty counts as unset | Six-write commit-phase test control. An operation-specific arm file selects one attempt and a before/after commit phase; claimed/reached/release files coordinate bounded observation. A reached acknowledgement distinguishes an actual `visible_commit` from no-op `state_confirmation`. Before-commit holds keep a write lock: never enable this control for release timing or lock measurements. The supervisor never passes it to serve. |
| `RECALL_TOPIC_PAUSE_BEFORE_PUBLISH` | `recall serve` and every `recall topic add`, `recall topic remove`, `recall topic alias-add` and `recall topic merge` run | File path; empty counts as unset | A staged Topic write that has finished its staging (an alias add has none) holds before it publishes, with its lease still renewed, until a file exists at this path, the call ends or the lease is lost, so a test can observe a written, unpublished stage. The write polls for the file every 50 ms and reads the variable at each call, in the process that runs the write. Unset, a staged write publishes at once. The supervisor never passes it to serve. |
| `RECALL_TOPIC_LEASE_TTL_MS` | `recall serve` and every `recall` command that opens the store; a read-only open ignores it | Positive whole number of milliseconds in base 10; empty, malformed, zero, negative or too large counts as unset, with nothing printed | Replaces the 30-second Topic owner lease period, and with it the renewal and sweep intervals derived from that period, so a test that launches processes can expire a lease in milliseconds. Unset, the period is 30 seconds. Each process reads the variable once, when it opens the store, so every process that should agree on the period needs the same value. The supervisor never passes it to serve. |
| `RECALL_TOPIC_CLEANUP_PAUSE` | `recall serve` | File path; empty counts as unset | Holds Topic clean-up while the file does not exist: while this variable names a file that is missing, serve's background clean-up of removed values, deleted Topics, merges and abandoned stages, including vector chunk deletions and compaction batches, runs no batch, and once a file exists at the path the batches run, so a test can observe the rows before they are reclaimed. Serve polls the file about every 50 ms and reads the variable at each pass. The expired-lease sweep ignores it and keeps running. Unset, nothing pauses and clean-up runs as normal. The supervisor never passes it to serve. |

The fake tier is described in
[Embedder tier selection](#embedder-tier-selection); the full rules for the
`RECALL_FAKE_*` variables are in the `internal/embed/fake` package comment,
those for `RECALL_EMBED_GATE_LOG`, its line format included, are in the
`internal/embedgate` package comment, and those for `RECALL_TOPIC_TX_LOG`,
its line format included, are in the comments of
`internal/store/topic_txrecord.go`, those for `RECALL_TOPIC_LEASE_TTL_MS` are
in the comments of `internal/store/topic_lease.go`, and those for
`RECALL_TOPIC_PAUSE_BEFORE_PUBLISH` are in the comments of
`internal/core/topics_staged.go`, and those for `RECALL_TOPIC_CLEANUP_PAUSE`
are in the comments of `internal/worker/topic_cleanup.go`. The commit-phase
control's file protocol and boundary rules are in the package comment of
`internal/topicwritecontrol/control.go`; tests use the owned helpers in
`testkit/topic_retry_fixture.go`.

---

## 7. Release validation

After initial deployment and after every upgrade, run:

```
make release-validate
```

This command:

1. Probes the embedder (`http://127.0.0.1:8080/info`) and the chunker
   (`http://127.0.0.1:8081/health`) — fails within ~10 s if either is
   unreachable.
2. Builds the `recall` binary.
3. Runs the release-tagged acceptance suite against the live sidecars the
   supervisor runs: the embedder on the GPU and the chunker where
   `chunker.device_mode` puts it (the CPU by default, or a GPU).

Override endpoints or the drain budget when `embedder.port` or
`chunker.port` is not the default, or a slower box needs more time:

```
make release-validate \
  RECALL_TEI_ENDPOINT=http://127.0.0.1:<embedder.port> \
  RECALL_LLM_ENDPOINT=http://127.0.0.1:<chunker.port> \
  RECALL_RELEASE_DRAIN_TIMEOUT=1h
```

As with install, pass already-expanded values: each one is taken literally,
whether given on the make command line or in the environment, so make syntax
such as `$(...)` is not expanded.

`RECALL_RELEASE_DRAIN_TIMEOUT` is a Go duration string (e.g. `"1h"`,
`"45m"`) that overrides the testkit corpus load-and-drain default budget
at process scope. See the Makefile header for authoritative wording.

`make release-validate` exiting 0 is the authoritative gate: every
release-tagged test passed and the deployment is valid to ship.
For exact-commit validation, current timeout and scratch-filesystem guidance,
and the required stopped-state backup before installing a release, follow the
[release procedure](../release.md#2-validate-that-exact-commit).

---

## 8. Query log (`RECALL_QUERY_LOG`)

`recall` records every executed message query — and every fresh-query refusal — to the
state-directory database (`recall.db`, §1). The one exception is a refusal for
a [config problem](#invalid-or-missing-file), which is not recorded. A fresh
query refused in a [connector deployment](#a-connector-deployment-is-permanent)
with `visibility config missing`, `caller identity missing` or
`caller not recognized` is recorded as one
refused row with that text as its `refusal_reason` and no `query_results`
rows; the caller's declaration is never stored. Refused message continuations and
refused annotates write no row. Poster reads (`recall poster list|get|lookup`,
`recall_poster_list|get|lookup`) and membership reads
(`recall poster conversations`, `recall conversation members` and their MCP
tools) are not queries and write no `query_log` rows; their
rejections are still recorded in `invocation_log` (see
[Poster availability and logging](../reference/posters.md#poster-availability-and-logging)
and [Membership availability and logging](../reference/membership.md#membership-availability-and-logging)).
The log lets feedback and eval
tooling attribute a result back to the request that produced it, and lets an
operator audit what was searched.

Topic calls also write a `query_log` row and a `topic_query_log` companion
after the caller-identity check, including refusals at tiers 4 to 9 with their
error text. Each page gets its own row pair. The no-row cases and refusal
parameter exceptions are in [Topic query logging](../reference/topic-overview.md#topic-query-logging).

Four tables hold the log — the three query tables below, plus `invocation_log`
for rejected invocations (documented under the evidence contract further down):

- `query_log` — one row per executed message query, fresh message refusal or
  logged Topic call: `id`, `request_id`,
  `timestamp`, `surface` (`cli`, `rest`, `mcp`, or `direct`; `rest` appears only
  on historical rows recorded before the REST surface was removed),
  the query `text`,
  the `intent` (the caller's natural-language question; SQL NULL when absent),
  `mode`, `filters_json`, `k`, `half_life_days`, `refused` / `refusal_reason`,
  `latency_ms`, `result_count`, and `has_more`. `filters_json` records a
  [poster filter](../reference/query.md#poster-filter) value as supplied,
  not the posters it resolved to.
- `query_results` — one row per delivered result envelope, keyed to its
  `query_log` row: `rank` (1-based delivery order), `item_id` (the envelope's
  smallest constituent item ID), and the final delivered `score`.
- `topic_query_log` — one companion per Topic `query_log` row:
  `query_log_id` (unique, referencing `query_log.id`), `operation` (the MCP
  tool name without `recall_`) and `topic_params_json` (a JSON object stored
  as SQLite TEXT). A `query_log` row with a companion is a Topic row;
  message rows have no companion, and Topic rows have no `query_results`.

### Topic columns and parameters

Every Topic row has a fresh `request_id`, entry-time Unix-seconds
`timestamp`, `surface`, entry-to-outcome `latency_ms`, and `refused`.
`refusal_reason` is the actual error text for a refusal and NULL on success.
Other columns follow these rules:

| Column | Topic contents |
|--------|----------------|
| `text` | Submitted fresh search text only, including an explicitly empty string; NULL when absent, on continuations and for other operations. |
| `intent` | Submitted intent trimmed of whitespace; NULL when absent or empty after trimming. It has no effect on results. |
| `mode` | Search only: effective mode after a validated plan (including a continuation); otherwise submitted mode or the default `semantic`. NULL for other operations. |
| `k` | Paginated reads only: the resolved page size once available; otherwise submitted `k` or the fresh-call default `100`. NULL for an unusable cursor with no submitted `k`, and for other operations. |
| `result_count` | On success, rows delivered on this page for get/list/owners/search, submitted values for add/remove, submitted aliases for alias-add/remove (including duplicates and not-found results), `0` for delete/merge, NULL for usage. Every refusal records `0`. |
| `has_more` | The page's value for paginated reads, `false` on a refused read; NULL for other operations. |
| `filters_json`, `half_life_days` | Always NULL. |

The companion's `topic_params_json` permits only `key`, `into_key`,
`from_key` and `aliases`, in that deterministic order. Strings retain their
submitted form, before trimming or folding; alias arrays retain order and
duplicates. Absent fields are omitted, explicitly empty strings and `[]`
are preserved. A valid cursor continuation supplies none of these and
records `{}`. Refusal exceptions are defined in
[Topic query logging](../reference/topic-overview.md#topic-query-logging).
JSON uses normal string escaping with HTML escaping off. Invalid UTF-8
bytes become U+FFFD in the log only; validation and returned errors are
unchanged. Values, `owner` text, cursor text and the declaration are never
recorded in Topic rows.

**Privacy implication.** The raw query and intent text is persisted in the state
directory in cleartext, and `query_results` rows outlive the items they reference
(deleting an item does not purge log rows). On a shared box, a
privacy-sensitive corpus, or an ephemeral debugging run, treat the state
directory as containing a durable record of every search. Topic keys, aliases
and search text are cleartext too, and their log rows outlive the Topics
they name.

### The switch

| `RECALL_QUERY_LOG` value | Effect |
|--------------------------|--------|
| unset, empty, or `on` | Capture enabled (**default**). |
| `off` | Capture disabled: zero rows are written. |

The value is trimmed and case-folded, so `ON`, ` off `, and `On` are all
accepted. There is no CLI flag; the environment variable is the only knob.

With `off`, the query still runs and returns a byte-identical response — the
page-level `request_id` is still minted — only the durable log rows are
withheld.

Any other value is a hard configuration error naming the variable and both
accepted values:

```
RECALL_QUERY_LOG="maybe": unknown value (want "on" or "off")
```

`recall serve` fails this at startup and exits non-zero; a one-shot
`recall query` fails it at invocation, and so does a one-shot
`recall topic` command, after an invalid `topics.yaml`. In none of these cases
does the command proceed with a misconfigured audit knob.

A log-write failure never affects a query or Topic response: the served page and error
are returned unchanged, and at most one diagnostic line is written to the
`recall serve` log (or the one-shot command's stderr) per failed write.
For Topic calls, that diagnostic contains no submitted text.

### Inspecting the log

`sqlite3` against `recall.db` is the supported access path. Stop `recall serve`
first if you need a consistent read of a WAL database (§1). Example — the 10
most recent logged calls with their result counts:

```
sqlite3 "$RECALL_STATE_DIR/recall.db" \
  "SELECT datetime(timestamp,'unixepoch') AS ts, surface, mode, text, result_count
     FROM query_log
     ORDER BY id DESC
     LIMIT 10;"
```

To see the per-result ranks and scores for one request:

```
sqlite3 "$RECALL_STATE_DIR/recall.db" \
  "SELECT r.rank, r.item_id, r.score
     FROM query_results r
     JOIN query_log q ON q.id = r.query_log_id
    WHERE q.request_id = '<uuid>'
    ORDER BY r.rank;"
```

To list the ten most recent Topic calls and their operations:

```
sqlite3 "$RECALL_STATE_DIR/recall.db" \
  "SELECT datetime(q.timestamp,'unixepoch') AS ts, q.surface,
          t.operation, t.topic_params_json, q.result_count, q.refusal_reason
     FROM query_log q
     JOIN topic_query_log t ON t.query_log_id = q.id
    ORDER BY q.id DESC
    LIMIT 10;"
```

### The invocation log — evidence contract

`RECALL_QUERY_LOG` gates a further table under the same switch: `invocation_log`
records CLI and MCP invocations that `recall` *rejected* before they ever became
a query — parse failures, validation failures, and MCP dispatch/schema/handler
rejections. A rejected invocation never minted a `request_id` and produced no
results, so this table is separate from `query_log` by construction: it carries
no `request_id` and no foreign keys to `query_log` or the items.

This subsection is the evidence contract for those rows — the stable shape
downstream tooling reads. The CLI/MCP rejection-logging parity guarantees (identical
non-fatality and row shape) are stated in the
[surface reference](../reference/surfaces.md#cli-recall). Each column, with its
per-surface semantics:

| Column | Type | Contract |
|--------|------|----------|
| `id` | integer, autoincrement | Primary key. Also the read and eviction order key: rows are read newest-last by ascending `id`, and the retention cap evicts oldest-first by ascending `id`. |
| `timestamp` | integer | Unix seconds, stamped by the application at rejection time (same convention as `query_log.timestamp`). |
| `surface` | text | Exactly `cli` or `mcp` — never `rest` or `direct`. |
| `rejection_class` | text | One of the closed five-value set below. |
| `tool_name` | text, nullable | SQL NULL on CLI rows. On MCP rows, the verbatim attempted tool name — including a hallucinated name the caller invented for an unregistered tool. For an unknown tool the name is the only part of the call recorded: `raw_input` is `{}`. |
| `raw_input` | text | CLI: the post-binary argv as a JSON array of strings, with every `--principal` value replaced by `[redacted]` (`--principal`, `[redacted]` and `--principal=[redacted]`); `--principal-env` and the variable name it was given are kept as typed. A rejection that names an unknown command, or an unknown subcommand under a recognized group, keeps argv only up to and including that name: `recall --principal work:U0EXAMPLE01 topik add "Example Person" "likes tea"` is stored as `["--principal","[redacted]","topik"]`. A rejection of a `recall topic` command keeps only recall's own names: the command path, the flag names it defines and `--`, with every other token, a `--principal-env` variable name and every `--state-dir` value included, stored as `[redacted]`; an unknown subcommand under `topic` is stored as `["topic","[redacted]"]`, and `recall topic usage --owner work:U0EXAMPLE01 --bogus` as `["topic","usage","--owner","[redacted]","[redacted]"]`. Every other CLI rejection keeps its full argv. MCP: for `mcp_schema` and `mcp_handler`, the verbatim raw tool-call arguments JSON, except for a Topic tool (see `mcp_schema` below); an MCP call with no arguments is stored as the literal `{}` (two bytes, no coercion to `""` or `null`). For `mcp_dispatch` (an unknown tool) it is always `{}`, whatever arguments the call carried: a call of `recall_topic_ad` with an argument object is stored as `{}`. No declared caller value is stored on either surface: the MCP header is never recorded. |
| `error_text` | text | The exact caller-facing rejection text. CLI: the message after the `recall: ` prefix. MCP: the tool-error `TextContent`, or — for a dispatch rejection — the JSON-RPC error message. One exception: when a CLI rejection names an unknown command or subcommand and cobra reported a flag error, the stored text is the fixed form `unknown command "<name>" for "<command path>"`, so nothing typed after the name is stored; stderr still shows the flag error. |

**The closed five-class set.** `rejection_class` is one of exactly these five,
stamped as a constant at the hook site that turned the invocation away; no sixth
value exists and no class is ever derived from error prose:

- `cli_parse` — a CLI parse rejection (flags/positional args) before the
  subcommand body ran.
- `cli_validation` — a CLI validation rejection inside the subcommand body,
  before any core call.
- `mcp_dispatch` — an unknown or hallucinated tool name, rejected at the MCP
  receiving middleware before any handler was selected. The row keeps the
  name and `{}`, never the arguments.
- `mcp_schema` — a known tool whose arguments failed schema validation. For
  `recall_topic_usage` the row keeps the argument object's property names with
  every value stored as `[redacted]` (the placeholder alone when the arguments
  are not an object), so `{"owner":"work:U0EXAMPLE01","bogus":1}` is stored as
  `{"owner":"[redacted]","bogus":"[redacted]"}`.
- `mcp_handler` — a handler-level validation rejection, after schema validation
  but before the core call.

The [caller refusals](../reference/connector-deployments.md#caller-refusals)
(`visibility config missing`, `caller identity missing`,
`caller not recognized`) and config-problem refusals of a connector
deployment are not rejections: they write no
`invocation_log` row. The Topic refusals (`accepted caller identity required`,
`admin caller required`, the owner texts and `database unavailable`) are not
rejections either, and only a Topic tier-1 rejection (a CLI parse failure or
an MCP schema failure) writes a row; no `mcp_handler` row is written for a
Topic tool. Both caller-flag rejections (both flags given, or a
flag on `recall serve`, `recall supervise` or `recall secrets`) are
`cli_validation` rows.

**A CLI row goes to the invocation's state directory.** When argv carries
`--state-dir`, a CLI rejection's row is written only in the directory it
names, wherever the flag sits and even when the rejection — an unknown
command, an unknown flag — came before the flag was parsed;
`RECALL_STATE_DIR` and the default never apply. Only an
invocation without `--state-dir` records its row in the directory
`RECALL_STATE_DIR` or the default resolves (§1). A `--state-dir` with an
empty, whitespace-only or missing value writes no row anywhere. A
`--state-dir` typed after an unknown command name still picks the
directory, although the row's `raw_input` stops at the name.

**The install step writes no row.** Rejections of the hidden
[`recall install visibility-config`](../reference/operator-commands.md#recall-install-visibility-config-cli-only-install-step)
(and of its `recall install` group) are classified `cli_parse` or
`cli_validation` like any other, but are never recorded: writing a row
opens the state directory's database, creating and migrating it when
absent, and `make install` runs this step before any database may exist.

**Four pre-dispatch MCP cases produce no row.** A malformed JSON-RPC frame, a
call to an unknown JSON-RPC method (a method name the server does not implement,
e.g. `no/such/method` — the well-known methods `initialize`, `tools/list`, and
`tools/call` are all served normally), a `tools/call` whose params fail to
unmarshal (the SDK screens the request shape before the receiving middleware, and
the stdio bridge rejects it locally without forwarding), and a request over the
MCP request size limit (refused by serve, or by the stdio bridge before
forwarding; see [MCP tools](../reference/mcp.md)) are turned
away before the dispatch hook observes them, so none writes an `invocation_log`
row.

**Absence is ambiguous.** A rejection that produced no row can mean any of five
things and the table cannot distinguish them: logging was off (`RECALL_QUERY_LOG`
= `off`), the write was attempted and failed (a non-fatal write failure is
swallowed — see the query-log non-fatality note above), the rejection was one
of the pre-dispatch MCP cases that never reaches the hook, it was a rejection
of the install step above, or it was a CLI rejection whose `--state-dir` was
empty, whitespace-only or missing its value. Do not read a missing
row as proof an invocation was accepted.

**JSON-RPC code and data are not stored.** For an MCP dispatch rejection only the
`error_text` (the JSON-RPC error message) is persisted; the numeric error code
and any structured `data` are not. The wire stability of the code and data is
covered by the MCP wire tests, not by this log.

### The invocation log — operator knobs

The invocation log records CLI and MCP invocations `recall` rejected before they
became a query — an unknown flag on `recall query`, a hallucinated MCP tool name,
arguments that failed schema validation. Because a rejected invocation never
minted a `request_id`, it cannot appear in `query_log`; this table is the only
durable evidence that the rejection happened. The row shape, the five rejection
classes, and the caveats are the evidence contract above.

**Gate.** The invocation log is gated by the same `RECALL_QUERY_LOG` switch that
gates `query_log` — see [The switch](#the-switch). There is no separate knob:
`off` withholds `invocation_log` rows just as it withholds `query_log` rows.

**Privacy implication.** A rejection of an unknown command, subcommand or
tool keeps only the name: the CLI row stops its argv at that name, and the MCP
row stores `{}` in place of the arguments. A Topic rejection never stores
argument text: its CLI row keeps only recall's own names and its MCP row only
property names. Every other row stores the caller's
raw input verbatim in cleartext in the state directory: the post-binary argv
(with `--principal` values redacted) for a CLI rejection, and the raw tool-call
arguments for an `mcp_schema` or `mcp_handler` rejection, alongside the
rejection `error_text`. As with the query log, treat the state directory as a
durable cleartext record — on a shared box or a privacy-sensitive deployment,
argv and tool arguments (which may carry query text or filter values) persist
here even though the invocation was turned away.

**Retention cap (`RECALL_INVOCATION_LOG_CAP`).** The table is bounded by a fixed
row cap, evicting oldest-first once a write would exceed it. The default is
`10000` rows; unset or empty keeps the default, and a positive decimal integer
overrides it. There is no CLI flag; the environment variable is the only knob.

A malformed value — non-integer, zero, or negative — is handled differently on
each surface, and the contrast is deliberate:

| Surface | Malformed `RECALL_INVOCATION_LOG_CAP` |
|---------|----------------------------------------|
| `recall serve` | Refuses to start and exits non-zero, even when logging is `off` — a misconfigured retention knob must not fall through to the default. |
| `recall` one-shot CLI rejection path | Skips the invocation-log write silently. The command's output and exit code are byte-identical to a run with the write disabled; the bad cap never disturbs the rejection already being reported. |

**Non-fatality.** A log-write failure never changes a command's outcome. On the
CLI rejection path this is stronger than the query log's at-most-one-diagnostic-line
posture: the write adds **zero** additional bytes to any stream on every path, so
a failed invocation-log write produces no diagnostic line at all and leaves the
command's output byte-identical.

To read the log, `sqlite3` against `recall.db` is the supported access path; stop
`recall serve` first for a consistent read of a WAL database (§1). Example — the
20 most recent rejections, newest-first:

```
sqlite3 "$RECALL_STATE_DIR/recall.db" \
  "SELECT datetime(timestamp,'unixepoch') AS ts, surface, rejection_class, error_text
     FROM invocation_log
     ORDER BY id DESC
     LIMIT 20;"
```
