# recall

`recall` is a local search service. `recall serve` runs the resident
process that hosts the MCP surface and drives the ingest workers.

## Install

These steps take a fresh Linux x86_64 machine to a Slack workspace your bots
can search. Step 1 also links the Lexical-Only path. Run every command in
bash as the user that will run recall; each step links the
[operator doc](docs/operator/setup.md) covering it in full. Placeholders:
`C0EXAMPLE01` is a Slack channel ID, `U0EXAMPLE01` a Slack user ID, `work`
the instance name and `<bot dir>` a bot's working directory. Set in every shell:

```
SIDECARS="$HOME/.local/share/recall-sidecars"  # models and sidecar binaries
STATE="$HOME/.local/share/recall"              # recall's default state directory
```

### 1. Prerequisites

For no GPU, a non-NVIDIA GPU, or an NVIDIA device under 8 GB, follow the
[Lexical-Only Deployment](docs/operator/lexical-only.md). The steps below
enable semantic search with an NVIDIA GPU (whole or a MIG slice).
Choose your GPU-Class row in the [Model Guide](docs/operator/model-guide.md#suggestions)
for the batch limit and chunker placement used below.

- **Tools:** bash 5.1+, `flock` and `setsid` (util-linux), GNU coreutils
  (including `timeout`), git, make, curl, python3, tar with xz, openssl and
  `ss` (Ubuntu 22.04 has all).
- **Local Go 1.26.x** (`go.mod` names 1.26.1), with `~/.local/bin` on `PATH`:

  ```
  curl -fsSL https://go.dev/dl/go1.26.1.linux-amd64.tar.gz | sudo tar -C /usr/local -xz
  echo 'export PATH="/usr/local/go/bin:$HOME/.local/bin:$PATH"' >> ~/.profile && . ~/.profile && go version
  ```

- **NVIDIA driver** for compute capability 7.5 or newer (R570+ on Blackwell),
  and CUDA runtime 12.x (12.8+ on Blackwell; see step 4). The first command
  must print a path:

  ```
  env -i PATH=/usr/local/bin:/usr/bin:/bin sh -c 'command -v nvidia-smi'
  nvidia-smi -L && nvidia-smi --query-gpu=name,compute_cap,driver_version --format=csv
  ```

- **Disk and memory:** 17 GB free for `$SIDECARS` and `$STATE`, and 16 GB of
  RAM or more ([Disk pre-flight](docs/operator/provisioning.md#disk-pre-flight)).

### 2. Install recall

```
git clone https://github.com/gabemahoney/recall.git recall && cd recall
make install
go version -m ~/.local/bin/recall | grep vcs
```

`vcs.revision` equals `git rev-parse main` and `vcs.modified` is `false`.
[Install](docs/operator/install.md) lists what it writes, including
`~/.config/recall/supervisor.yaml` and an empty `$STATE/visibility.yaml`.
It also installs and enables `recall-supervise.service`. For startup after a
headless reboot, the operator must run `loginctl enable-linger`; install never
enables lingering. Reload an existing user manager with
`systemctl --user daemon-reload`. Finish the configuration below before
starting the service or rebooting; see
[boot autostart](docs/operator/supervisor-operations.md#autostart-after-reboot-without-login).
Desktop login autostart continues to work and shares the same single-loop lock.

### 3. Get the sidecar binaries

**Embedder:** the GPU build of TEI's `text-embeddings-router` v1.9.4, built
with Rust (rustup), `gcc`, `pkg-config`, `libssl-dev` and a CUDA toolkit
(`nvcc`). The build machine needs no GPU, but its glibc must not be newer than
the target's. Pick the row for your `compute_cap`:

| GPU | `compute_cap` | `CUDA_COMPUTE_CAP` | Feature | Toolkit |
|-----|---------------|--------------------|---------|---------|
| Turing (T4, RTX 20xx) | 7.5 | `75` | `candle-cuda-turing` | 12.2+ |
| Ampere, Ada Lovelace, Hopper (A100, A10, L4, L40, H100) | 8.0, 8.6, 8.9, 9.0 | `80`, `86`, `89`, `90` | `candle-cuda` | 12.2+ |
| Blackwell (RTX PRO 6000, RTX 50xx) | 12.0 | `120` | `candle-cuda-volta` | 12.8+ |

`candle-cuda-volta` omits flash attention, which does not build for 12.0; it
is the build proven live, on a MIG slice.

```
git clone https://github.com/huggingface/text-embeddings-inference && cd text-embeddings-inference && git checkout v1.9.4
export CUDA_COMPUTE_CAP=<from the table>
cargo build --release --bin text-embeddings-router --no-default-features -F <feature> -F http -F dynamic-linking
mkdir -p "$SIDECARS/bin" && cp target/release/text-embeddings-router "$SIDECARS/bin/"
```

**Chunker:** llama.cpp's prebuilt CPU `llama-server`, build `b11026`:

```
curl -fsSL https://github.com/ggml-org/llama.cpp/releases/download/b11026/llama-b11026-bin-ubuntu-x64.tar.gz | tar -xz -C "$SIDECARS"
```

It runs on the CPU by default; for a GPU, install a CUDA build in
`$SIDECARS/llama-cuda` as in [Step 5: CUDA chunker](docs/operator/provisioning-gpu.md#step-5-cuda-chunker-only-for-a-gpu-mode)
(its `<recall sidecar dir>` is `$SIDECARS`), stopping before its part 4.

### 4. Fetch the models

The embedding model's `refs/main` is written last; if it is missing, run the
block again ([Provisioning](docs/operator/provisioning.md)):

```
model_id=Qwen/Qwen3-Embedding-0.6B; repo="$SIDECARS/hub/models--Qwen--Qwen3-Embedding-0.6B"
( set -euo pipefail
  commit=$(curl -fsS "https://huggingface.co/api/models/$model_id/revision/main" | python3 -c 'import json,sys; print(json.load(sys.stdin)["sha"])')
  curl -fsS "https://huggingface.co/api/models/$model_id/revision/$commit" \
    | python3 -c 'import json,sys; print("\n".join(s["rfilename"] for s in json.load(sys.stdin)["siblings"]))' \
    | while IFS= read -r f; do mkdir -p "$(dirname "$repo/snapshots/$commit/$f")"
        curl -fsSL --retry 3 -o "$repo/snapshots/$commit/$f" "https://huggingface.co/$model_id/resolve/$commit/$f"; done
  mkdir -p "$repo/refs" && printf %s "$commit" > "$repo/refs/main" )
# The chunking model, in two parts that are never merged:
mkdir -p "$SIDECARS/chunker" && for p in qwen2.5-7b-instruct-q5_k_m-0000{1,2}-of-00002.gguf; do
  [ -e "$SIDECARS/chunker/$p" ] || { curl -fsSL --retry 3 -o "$SIDECARS/chunker/$p.partial" \
    "https://huggingface.co/Qwen/Qwen2.5-7B-Instruct-GGUF/resolve/main/$p" && mv "$SIDECARS/chunker/$p.partial" "$SIDECARS/chunker/$p"; }; done
```

Check the embedder's CUDA libraries. If a line reads `not found`, or the
runtime is older than 12.8 on Blackwell, fetch them as in
[CUDA runtime](docs/operator/provisioning.md#step-3-cuda-runtime-only-if-step-2-failed)
(`<recall sidecar dir>` is `$SIDECARS`; stop before its restart, as step 7
starts the supervisor) and set `runtime_lib_dir` in step 5; never use a
`compat` directory:

```
env -i PATH=/usr/local/bin:/usr/bin:/bin ldd -r "$SIDECARS/bin/text-embeddings-router" | grep -E 'cudart|cublas|curand|compat|not found'
```

### 5. Fill in `supervisor.yaml`

The supervisor refuses the template until `embedder` and `chunker` are set.
This example uses the 24 GB CPU-chunker row; apply your chosen Model Guide
row's batch limit and `chunker.device_mode`, binary and device settings
before starting:

```
cat > ~/.config/recall/supervisor.yaml <<EOF
serve:
  mcp_port: 7318
embedder:
  binary: $SIDECARS/bin/text-embeddings-router
  model: $SIDECARS/hub
  model_id: Qwen/Qwen3-Embedding-0.6B
  # runtime_lib_dir: $SIDECARS/cuda-runtime   # only if step 4 fetched it
  args: ["--dtype", "float32", "--max-batch-tokens", "8192", "--max-batch-requests", "1"]
chunker:
  binary: $SIDECARS/llama-b11026/llama-server       # a GPU mode: $SIDECARS/llama-cuda/llama-server
  model: $SIDECARS/chunker/qwen2.5-7b-instruct-q5_k_m-00001-of-00002.gguf
  # device_mode: dedicated                         # default cpu; dedicated or shared need the CUDA build
  # runtime_lib_dir: $SIDECARS/cuda-runtime        # only if the CUDA chunker needs it
  args: ["--ctx-size", "16384", "--parallel", "1", "--threads", "8"]
EOF
```

In `chunker.args` keep `--ctx-size 16384`,
keep `--threads` well under `nproc`, and add no device flag
([Supervisor config file](docs/operator/supervisor-config.md)).

To run the chunker on the embedder's GPU, set `device_mode: shared`; on a
24 GB device also set `--max-batch-tokens 4096` in `embedder.args`, or the
embedder runs out of memory beside the chunker, and Topic queries over that
limit are refused whole ([Chunking sidecar](docs/operator/setup.md#5-chunking-sidecar-chunker)).

### 6. Write `model_config.yaml`

Its `embedding_model` equals `embedder.model_id`
([`model_config.yaml`](docs/operator/setup.md#2-model_configyaml)):

```
mkdir -p "$STATE" && echo 'embedding_model: Qwen/Qwen3-Embedding-0.6B' > "$STATE/model_config.yaml"
```

### 7. Start and check health

```
~/.local/bin/recall-supervise-start
recall status
```

Within a few minutes status shows `supervisor`, `chunker`, `embedder` and
`serve` all `running` and the query path `operational`; ingest reads
`not_operational` (`no ingest source configured`) until step 11. Then prove
the embedder runs on the GPU:

```
grep -E 'on Cuda|on Cpu|Using CPU instead|Warming up|Ready|DriverError|CUDA_ERROR' "$STATE/logs/embedder.log"
curl -fsS http://127.0.0.1:8080/embed -H 'Content-Type: application/json' -d '{"inputs":"recall GPU proof"}' | python3 -c 'import json,sys; print(len(json.load(sys.stdin)[0]))'
```

The log shows `Starting ... on Cuda`, `Warming up model` and `Ready`, with no
`Using CPU instead`, `DriverError` or `CUDA_ERROR`, and the embed prints
`1024` ([GPU proof](docs/operator/provisioning-gpu.md#gpu-proof)). After
editing `supervisor.yaml`, run `recall supervise stop`, then the start command.

### 8. Create the Slack app and get the user token

recall needs exactly one Slack credential: the user token (`xoxp-`) made
here. It needs no bot token (`xoxb-`) and no app-level token (`xapp-`); do
not create either, and set no Slack environment variable.

1. At [api.slack.com/apps](https://api.slack.com/apps), choose **Create New
   App**, **From an app manifest**, pick the workspace and paste
   `slack-connector-app-manifest.yml` from the repo root. Add no scope, and
   never turn on token rotation.
2. Under **OAuth & Permissions**, install the app as the user whose access
   recall should have (a workspace admin may need to approve it). Copy the
   **User OAuth Token**, which starts `xoxp-`
   ([The Slack connector](docs/operator/setup.md#3-the-slack-connector)).

### 9. Write the secrets file

One regular file you own, mode 600, outside every git repository and `$STATE`,
holds the admin secret and the Slack token. Paste the token at the prompt:

```
f="${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env"
mkdir -p "$(dirname "$f")" && ( umask 077 && : >> "$f" ) && chmod 600 "$f"
printf 'admin_secret=%s\n' "$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=')" >> "$f"
read -rs -p 'Slack user token: ' tok && printf 'slack_work_token=%s\n' "$tok" >> "$f"; unset tok; echo
stat -c '%A %U %F' "$f"
```

Run each `printf` line once. `stat` prints `-rw-------`, your user and
`regular file`; re-run it after every reboot ([Secrets file](docs/operator/secrets.md)).

### 10. Declare the Slack instance in `connectors.yaml`

An instance makes this a connector deployment for good: every message read
must declare its caller. First check `ls -l "$STATE/visibility.yaml"`; it
lists the empty file step 2 wrote.

```
cat > "$STATE/connectors.yaml" <<'EOF'
instances:
  - name: work                 # permanent once it has ingested; 1-32 of a-z 0-9 - _; never "slack"
    kind: slack
    token_key: slack_work_token
    channels:                  # the allowlist: only these channels are read
      - C0EXAMPLE01
EOF
```

Your 1:1 DMs with bots in an allowlisted channel are read too
([Instances](docs/operator/connectors.md#instances),
[DMs with bots](docs/operator/slack-connector.md#dms-with-bots)).

### 11. Restart serve and check the backfill

```
recall supervise restart serve
recall status
```

Status shows `mode: enforced`, `admin secret: present` and the instance
`backfilling`, then `ok` ([Health checks](docs/operator/health-checks.md)).

### 12. Give each bot its own MCP entry

Each bot declares its own poster ID, `<instance>:<Slack user ID>`, and sees
only its own conversations. List them:

```
recall poster list --bot --source work --include-gone=false
```

Add each entry at **local** scope in the bot's directory (never `user` or `project`):

```
cp -p ~/.claude.json ~/.claude.json.bak
(cd <bot dir> && claude mcp add --scope local recall -- "$HOME/.local/bin/recall" mcp-stdio --mcp-port 7318 --principal work:U0EXAMPLE01)
(cd <bot dir> && claude mcp get recall)
```

If the bot's sessions use their own `CLAUDE_CONFIG_DIR`, set it on each
`claude` command and back up `.claude.json` there instead. `claude mcp get`
shows `Scope: Local config`; never run `claude mcp list` in a bot's
directory. Restart the bot once to load the entry. The first check returns
only that bot's conversations; the second is refused with
`caller identity missing` ([Bot onboarding](docs/operator/visibility.md#bot-onboarding)):

```
recall query "<a word from one of the bot's channels>" --mode lexical --principal work:U0EXAMPLE01
recall query "<the same word>" --mode lexical
```

### 13. Install the recall-search skill per bot

[The skill](docs/skills/recall-search/SKILL.md) teaches an agent to search
past conversations. From the checkout, copy it in with each bot's poster ID:

```
b=<bot dir>; id=work:U0EXAMPLE01
mkdir -p "$b/.claude/skills/recall-search"
sed "s/work:U0EXAMPLE01/$id/g" docs/skills/recall-search/SKILL.md > "$b/.claude/skills/recall-search/SKILL.md"
```

Never install it user-wide (`~/.claude/skills`, or `skills` in a shared
`CLAUDE_CONFIG_DIR`): a personal skill overrides every project's copy, so
all bots would declare one ID. In a git repository, add
`.claude/skills/recall-search/` to `<bot dir>/.git/info/exclude`.

For install problems, see [Install troubleshooting](docs/operator/setup.md#install-troubleshooting).

## Release validation

With semantic search on, after initial deploy, after every upgrade and
before any release, run `make release-validate` from a shell whose PID
namespace matches its mounted `/proc`: it probes both sidecars,
builds `recall` and runs the release-tagged acceptance suite; exit code zero
means every test passed. Lexical-Only deployments use the guide's CLI/MCP
health checks instead.
