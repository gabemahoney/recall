# recall

`recall` is a local semantic-search service. `recall serve` runs the resident
process that hosts the MCP surface and drives the ingest workers.

## Install

These steps take a fresh Linux x86_64 machine with an NVIDIA GPU (a whole GPU
or a MIG slice) to a Slack workspace your bots can search. Run every command
in bash, as the user that will run recall. Each step links to its section of
the full [operator guide](docs/operator/setup.md). Placeholders:
`C0EXAMPLE01` is a Slack channel ID, `U0EXAMPLE01` a Slack user ID, `work` the
connector instance name and `<bot dir>` a bot's working directory. Set these
in every shell you use:

```
SIDECARS="$HOME/.local/share/recall-sidecars"  # models and sidecar binaries
STATE="$HOME/.local/share/recall"              # recall's default state directory
```

### 1. Prerequisites

- **Tools:** bash 5.1+, `flock` and `setsid` (util-linux), GNU coreutils, git,
  make, curl, python3, tar with xz, openssl and `ss` (Ubuntu 22.04 has all).
- **Local Go 1.26.x** (`go.mod` names 1.26.1), with `~/.local/bin` on `PATH`:

  ```
  curl -fsSL https://go.dev/dl/go1.26.1.linux-amd64.tar.gz | sudo tar -C /usr/local -xz
  echo 'export PATH="/usr/local/go/bin:$HOME/.local/bin:$PATH"' >> ~/.profile && . ~/.profile && go version
  ```

- **NVIDIA driver** for compute capability 7.5 or newer (R570+ on Blackwell).
  The first command must print a path, since the supervisor's `PATH` is only
  `/usr/local/bin:/usr/bin:/bin`:

  ```
  env -i PATH=/usr/local/bin:/usr/bin:/bin sh -c 'command -v nvidia-smi'
  nvidia-smi -L && nvidia-smi --query-gpu=name,compute_cap,driver_version --format=csv
  ```

- **CUDA runtime** 12.x (12.8+ on Blackwell). A host with only the driver's
  libraries fetches the four the embedder needs, without root, in step 4.
- **Disk and memory:** 17 GB free for `$SIDECARS` and `$STATE` (6.6 GB of
  models, 1 GB of CUDA runtime if fetched, the 8 GB floor recall keeps free,
  and about 0.5 GB of database per 50,000 messages; see
  [Disk pre-flight](docs/operator/setup.md#disk-pre-flight)), plus about 5 GB
  while a GPU chunker is built from source. 16 GB of RAM or more: the
  chunker takes about 7 GB on the CPU (or about 6 GB on its GPU instead), the
  embedder 3 GB, plus on its GPU about 3 GB at rest and about 20 GB at its
  peak with step 5's arguments; a smaller `--max-batch-tokens` lowers that
  peak ([Config file](docs/operator/setup.md#config-file)).

### 2. Install recall

```
git clone https://github.com/gabemahoney/semantic-search.git recall && cd recall
make install
go version -m ~/.local/bin/recall | grep vcs
```

`vcs.revision` equals `git rev-parse main` and `vcs.modified` is `false`. This
installs `recall` and the supervisor scripts in `~/.local/bin`, an autostart
entry, `~/.config/recall/supervisor.yaml` and an empty `$STATE/visibility.yaml`
([Install](docs/operator/setup.md#install)).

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

`candle-cuda-volta` is the build without flash attention, whose kernels do
not build for 12.0. That build on a MIG slice is the one proven live; for
other GPUs see [TEI's README](https://github.com/huggingface/text-embeddings-inference).

```
git clone https://github.com/huggingface/text-embeddings-inference && cd text-embeddings-inference && git checkout v1.9.4
export CUDA_COMPUTE_CAP=<from the table>
cargo build --release --bin text-embeddings-router --no-default-features -F <feature> -F http -F dynamic-linking
mkdir -p "$SIDECARS/bin" && cp target/release/text-embeddings-router "$SIDECARS/bin/"
```

If `git config --get-regexp 'url\..*\.insteadof'` shows GitHub HTTPS
rewritten to SSH and `cargo build` fails to fetch a Git dependency, rerun it
with `CARGO_NET_GIT_FETCH_WITH_CLI=true` exported: Cargo then fetches with
your `git` and the authentication it already uses.

**Chunker:** llama.cpp's prebuilt CPU `llama-server`
([§5](docs/operator/setup.md#5-chunking-sidecar-chunker)); build `b11026` is
proven live:

```
curl -fsSL https://github.com/ggml-org/llama.cpp/releases/download/b11026/llama-b11026-bin-ubuntu-x64.tar.gz | tar -xz -C "$SIDECARS"
```

**GPU chunker (optional):** the chunker runs on the CPU by default. To run
it on a second GPU or MIG device (`chunker.device_mode: dedicated`) or on
the embedder's (`shared`), it needs a CUDA build of `llama-server` in its
own directory. Try the prebuilt one; nothing printed means it runs here:

```
mkdir -p "$SIDECARS/llama-cuda" && curl -fsSL https://github.com/ggml-org/llama.cpp/releases/download/b11026/llama-b11026-bin-ubuntu-cuda-12.8-x64.tar.gz | tar -xz -C "$SIDECARS/llama-cuda" --strip-components=1
env -i PATH=/usr/local/bin:/usr/bin:/bin ldd -r "$SIDECARS/llama-cuda/llama-server" "$SIDECARS/llama-cuda/libggml-cuda.so" | grep -E 'not found|compat'
```

The prebuilt CUDA archives need glibc 2.38, so on Ubuntu 22.04 the check
prints `` `GLIBC_2.38' not found ``. Then build it from source, without
root: delete the archive's files and set these variables, with `<arch>` your
`compute_cap` without the dot (such as `120` on Blackwell):

```
rm -rf -- "$SIDECARS/llama-cuda"
dst="$SIDECARS/llama-cuda" src="$SIDECARS/chunker-build" tag=b11026 release=12.8.1 arch=<arch>
base=https://developer.download.nvidia.com/compute/cuda/redist
```

Then, in
[Step 5: CUDA chunker](docs/operator/setup.md#step-5-cuda-chunker-only-for-a-gpu-mode),
run only part 2's three blocks after its variables (part 2 lists the build
tools) and part 3's first check, which is the check above on the new build.
The variables above replace Step 5's and part 2's. Skip part 1, which you
just ran, and part 4: step 5 below configures the chunker and step 7 starts
it. Lines naming only `libcudart`, `libcublas` or `libcublasLt` as
`not found`, from either build, mean fetching step 4's CUDA runtime and
setting `chunker.runtime_lib_dir` to it in step 5.

### 4. Fetch the models and, if needed, the CUDA runtime

Details: [Provisioning](docs/operator/setup.md#provisioning). The embedding
model's `refs/main` is written last; if it is missing, run the block again:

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

Check the embedder's CUDA libraries:

```
env -i PATH=/usr/local/bin:/usr/bin:/bin ldd -r "$SIDECARS/bin/text-embeddings-router" | grep -E 'cudart|cublas|curand|compat|not found'
```

If a line reads `not found`, or the runtime is older than 12.8 on Blackwell,
fetch the four libraries (any release from 12.8 on) and set `runtime_lib_dir`
in step 5. Fetch them too when step 3's GPU chunker check named a CUDA
library. Never use a `compat` directory
([CUDA runtime](docs/operator/setup.md#step-3-cuda-runtime-only-if-step-2-failed)):

```
rt="$SIDECARS/cuda-runtime"; dl="$SIDECARS/cuda-download"; base=https://developer.download.nvidia.com/compute/cuda/redist
( set -euo pipefail; mkdir -p "$rt" "$dl"
  curl -fsS "$base/redistrib_12.8.1.json" | python3 -c 'import json,sys; d=json.load(sys.stdin); print("\n".join(d[k]["linux-x86_64"]["relative_path"] for k in ("cuda_cudart","libcublas","libcurand")))' \
    | while IFS= read -r p; do curl -fsSL --retry 3 -o "$dl/$(basename "$p")" "$base/$p"; done
  tar -xJf "$dl"/cuda_cudart-*.tar.xz -C "$rt" --strip-components=2 --wildcards '*/lib/libcudart.so.12*'
  tar -xJf "$dl"/libcublas-*.tar.xz -C "$rt" --strip-components=2 --wildcards '*/lib/libcublas.so.12*' '*/lib/libcublasLt.so.12*'
  tar -xJf "$dl"/libcurand-*.tar.xz -C "$rt" --strip-components=2 --wildcards '*/lib/libcurand.so.10*'
  rm -- "$dl"/*.tar.xz && rmdir -- "$dl" )
```

### 5. Fill in `supervisor.yaml`

The supervisor refuses the installed template until the `embedder` and
`chunker` keys are filled in. This writes the whole file:

```
cat > ~/.config/recall/supervisor.yaml <<EOF
serve:
  mcp_port: 7318
embedder:
  binary: $SIDECARS/bin/text-embeddings-router
  model: $SIDECARS/hub
  model_id: Qwen/Qwen3-Embedding-0.6B
  # runtime_lib_dir: $SIDECARS/cuda-runtime   # only if step 4 fetched it
  # device: MIG-<uuid>                         # default: the first MIG device, else the first GPU
  args: ["--dtype", "float32", "--max-batch-tokens", "8192", "--max-batch-requests", "1"]
chunker:
  binary: $SIDECARS/llama-b11026/llama-server       # a GPU mode: $SIDECARS/llama-cuda/llama-server
  model: $SIDECARS/chunker/qwen2.5-7b-instruct-q5_k_m-00001-of-00002.gguf
  # device_mode: dedicated                         # default cpu; dedicated or shared need the CUDA build; shared on 24 GB: embedder --max-batch-tokens 4096
  # runtime_lib_dir: $SIDECARS/cuda-runtime        # only if step 3's check needed it
  args: ["--ctx-size", "16384", "--parallel", "1", "--threads", "8"]
EOF
```

Without `embedder.args` the flashless build fails its warm-up with a
`CUDA_ERROR`. `--ctx-size 16384` is the minimum: at 8192 long conversations
overflow the chunker's context and chunking stalls. Keep `--threads` well under
`nproc` ([Config file](docs/operator/setup.md#config-file)). The supervisor
sets the chunker's device itself, so `chunker.args` holds no device flag
such as `--n-gpu-layers` or `--device`. `shared` suits a single GPU with
room for both sidecars at their peaks. On a 24 GB device it needs
`"--max-batch-tokens", "4096"` in `embedder.args`: the embedder then peaks
at about 7 GB beside the chunker's 6 GB, while at 8192 it peaks at about
20 GB and runs out of memory. It peaks at warm-up and on every input of
that many tokens or more;
[§5](docs/operator/setup.md#5-chunking-sidecar-chunker) compares the modes.
That shared-mode limit is below the
[Topic query deployment rule](docs/operator/setup.md#topic-query-deployment-rule);
Topic queries exceeding it are refused whole.

### 6. Write `model_config.yaml`

Its `embedding_model` equals `embedder.model_id` ([§2](docs/operator/setup.md#2-model_configyaml)):

```
mkdir -p "$STATE" && echo 'embedding_model: Qwen/Qwen3-Embedding-0.6B' > "$STATE/model_config.yaml"
```

### 7. Start and check health

```
~/.local/bin/recall-supervise-start
recall status
```

Within a few minutes status shows `supervisor: running`, `chunker`,
`embedder` and `serve` all `running`, and the query path `operational`. The
ingest path reads `not_operational` with `no ingest source configured` until
steps 10 and 11 declare the Slack instance. serve's
MCP surface listens on `127.0.0.1:7318` only; stdio clients attach through
`recall mcp-stdio`. Then
prove the embedder runs on the GPU and check the model identity and chunker:

```
grep -E 'on Cuda|on Cpu|Using CPU instead|Warming up|Ready|DriverError|CUDA_ERROR' "$STATE/logs/embedder.log"
curl -fsS http://127.0.0.1:8080/embed -H 'Content-Type: application/json' -d '{"inputs":"recall GPU proof"}' | python3 -c 'import json,sys; print(len(json.load(sys.stdin)[0]))'
nvidia-smi
curl -fsS http://127.0.0.1:8080/info | python3 -c 'import json,sys; print(json.load(sys.stdin)["model_id"])'
sed -n 's/^embedding_model: *//p' "$STATE/model_config.yaml"
curl -fsS http://127.0.0.1:8081/props | python3 -c 'import json,sys; p=json.load(sys.stdin); print(p["default_generation_settings"]["n_ctx"], p["total_slots"])'
```

The log shows `Starting ... on Cuda`, `Warming up model` and `Ready`, with no
`Using CPU instead`, `DriverError` or `CUDA_ERROR` line. The embed prints
`1024`. The device in the embedder's status row (its row in the "MIG devices"
table on a MIG slice) uses about 2.5 GB or more. The next two lines print the
same hub ID, and the last prints `16384 1`
([Health check](docs/operator/setup.md#health-check),
[GPU proof](docs/operator/setup.md#gpu-proof)). The chunker's status row
shows `cpu` in `DETAIL`, or in a GPU mode its device; there `nvidia-smi`
lists a `llama-server` process using about 6 GB on that device
([Chunker GPU proof](docs/operator/setup.md#chunker-gpu-proof)). The
supervisor reads `supervisor.yaml` only at start and `make install` restarts
nothing, so after either run `recall supervise stop`, then the start command.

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
   **User OAuth Token**, which starts `xoxp-`. recall sees what that user sees
   ([The Slack connector](docs/operator/setup.md#3f-the-slack-connector)).

### 9. Write the secrets file

One file holds the admin secret and the Slack token. It must be a regular
file you own, mode 600, outside every git repository and outside `$STATE`, or
recall loads none of it. Paste the token at the prompt; it is not echoed:

```
f="${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env"
mkdir -p "$(dirname "$f")" && ( umask 077 && : >> "$f" ) && chmod 600 "$f"
printf 'admin_secret=%s\n' "$(openssl rand -base64 32 | tr '+/' '-_' | tr -d '=')" >> "$f"
read -rs -p 'Slack user token: ' tok && printf 'slack_work_token=%s\n' "$tok" >> "$f"; unset tok; echo
stat -c '%A %U %F' "$f"
```

Run each `printf` line once (a repeated key makes the file `rejected`). `stat`
prints `-rw-------`, your user and `regular file`. Some platforms reset file
permissions on reboot: re-run `stat` after every reboot and `chmod 600 "$f"` if
needed ([Secrets file and admin](docs/operator/setup.md#3c-secrets-file-and-admin)).

### 10. Declare the Slack instance in `connectors.yaml`

An instance makes the state directory a connector deployment for good: every
message read must then declare its caller. Confirm step 2's file exists first
(`ls -l "$STATE/visibility.yaml"`). A channel's ID is at the bottom of its details in Slack;
a bot's user ID is under **Copy member ID** in its profile.

```
cat > "$STATE/connectors.yaml" <<'EOF'
instances:
  - name: work                 # permanent once it has ingested; 1-32 of a-z 0-9 - _; never "slack"
    kind: slack
    token_key: slack_work_token
    channels:                  # the allowlist: only these channels are read
      - C0EXAMPLE01
      - C0EXAMPLE02
    dm_bots_only:              # optional: of your 1:1 DMs with bots, read only these bots'
      - U0EXAMPLE01
EOF
```

By default your 1:1 DMs with bots in an allowlisted channel are read;
`dm_bots_add` adds bots in no allowlisted channel and `dm_include: false` reads
no DM. Group DMs and DMs with humans are never read
([Instances](docs/operator/setup.md#instances),
[DMs with bots](docs/operator/setup.md#dms-with-bots)).

### 11. Restart serve and check the backfill

```
recall supervise restart serve
recall status
```

Status shows `mode: enforced`, `admin secret: present` and the instance
`backfilling`, then `ok`. For per-conversation progress, act as admin; the
secret never goes on a command line:

```
f="${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env"
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" recall status --principal-env ADMIN_CALLER
```

`FETCHED` equals `STORED` once a conversation's `BACKFILL` is `complete`
([Admin status check](docs/operator/setup.md#admin-status-check)). If Slack's
request budget is exceeded, lower `thread_reread_window` ([How D is set](docs/operator/setup.md#how-d-is-set)).

### 12. Give each bot its own MCP entry

Each bot declares its own poster ID, `<instance>:<Slack user ID>`, and sees
only its own conversations. List the bots recall knows:

```
recall poster list --bot --source work --include-gone=false
```

Add each entry at **local** scope in the bot's own directory, never `user` or
`project` scope, where every bot would share one identity. If the bot's
sessions use their own `CLAUDE_CONFIG_DIR`, set it on each `claude` command and
back up `.claude.json` there instead:

```
cp -p ~/.claude.json ~/.claude.json.bak
(cd <bot dir> && claude mcp add --scope local recall -- "$HOME/.local/bin/recall" mcp-stdio --mcp-port 7318 --principal work:U0EXAMPLE01)
(cd <bot dir> && claude mcp get recall)
```

`claude mcp get` shows `Scope: Local config`; never run `claude mcp list` in a
bot's directory, which starts every server it lists. Restart the bot. The
first check returns hits only from that bot's conversations; the second is
refused with `caller identity missing`:

```
recall query "<a word from one of the bot's channels>" --mode lexical --principal work:U0EXAMPLE01
recall query "<the same word>" --mode lexical
```

That restart is the only one the entry needs. The entry waits for serve, so
after a reboot or a serve restart the bot gets recall back on its own, with
no bot restart or `/mcp` reconnect.

Details: [Bot onboarding](docs/operator/setup.md#3e-bot-onboarding).

### 13. Install the recall-search skill per bot

[The skill](docs/skills/recall-search/SKILL.md) teaches an agent to answer
questions about past conversations with one well-chosen `recall query`. From
the recall checkout, copy it into each bot's directory with its poster ID:

```
b=<bot dir>; id=work:U0EXAMPLE01
mkdir -p "$b/.claude/skills/recall-search"
sed "s/work:U0EXAMPLE01/$id/g" docs/skills/recall-search/SKILL.md > "$b/.claude/skills/recall-search/SKILL.md"
```

Never install it user-wide (`~/.claude/skills`, or `skills` in a shared
`CLAUDE_CONFIG_DIR`): a personal skill overrides every project's copy, so all
bots would declare one ID. In a git repository, add
`.claude/skills/recall-search/` to `<bot dir>/.git/info/exclude`.

### 14. Troubleshooting

| Symptom | Cause and fix |
|---------|---------------|
| Instance `auth`; ingest `not_operational` (`connector instance "work": auth error`) | Slack refused the token, or none was found. Check that `token_key` names the key in the secrets file, the token starts `xoxp-` (a rotating app's `xoxe.xoxp-` fails) and status shows `admin secret: present` (else the file was not loaded). A fixed token is picked up within about 5 minutes, without a restart. |
| After step 11, `recall status` still shows ingest `not_operational` with `no ingest source configured` | serve found no connector instance: `$STATE/connectors.yaml` is missing or lists no instance (step 10), or a `config problem:` line names a file to fix. Fix it, then `recall supervise restart serve`. |
| `admin secret: rejected`; stderr `secrets file "<path>" not loaded: group or other permission bits are set` | `chmod 600` the file, then `recall supervise restart serve`. Re-check after every reboot. Other problems are named on the same line; `insecure` means the secret was not made with step 9's command. |
| Chunking stalls; `chunker.log` has `exceeds the available context size` | Set `--ctx-size 16384` or more in `chunker.args`, then `recall supervise stop` and start again. |
| `caller identity missing` | No caller was declared. Pass `--principal <instance>:<ID>`, or check the bot's entry with `claude mcp get recall` in its directory and restart the bot. |
| `caller not recognized` | The ID is not a known bot of a configured instance; take it from `recall poster list --bot`. |
| A bot's recall tool returns `recall serve unavailable, retrying` | serve is not up yet (after a reboot, say) or is restarting; the bot's entry reconnects by itself, so wait for status to show `serve` `running`. If it persists, check that the entry's `--mcp-port` (`claude mcp get recall` in the bot's directory) is serve's port. |
| A bot's recall tool fails with `missing required resultType` | The bot's `recall mcp-stdio` bridge predates v0.1.1, and its Claude Code (2.1.291 or later) speaks MCP revision 2026-07-28. [Reinstall](docs/operator/setup.md#reinstall), then restart the bot. |
| `visibility config missing` | Write an empty `$STATE/visibility.yaml`, then `recall supervise restart serve`. |
| Embedder log has `Using CPU instead`, `DriverError` or `CUDA_ERROR` | Check `embedder.args` (step 5), with `--max-batch-tokens 4096` in `shared` mode on a 24 GB device, and the CUDA runtime (step 4); a MIG-enabled GPU needs a MIG device ([Step 2](docs/operator/setup.md#step-2-gpu-attempt-and-proof)). |
| A child shows `port_conflict` | Another process holds the port; find it with `ss -ltnp 'sport = :8080'`. |
| chunker `not_started`, `nvidia-smi -L lists no GPU or MIG device besides the embedder's` | `dedicated` needs a second GPU or MIG device. On a single GPU use `device_mode: shared` (step 5 gives its `embedder.args`), or remove the key for `cpu`, then `recall supervise stop` and start again. |
| No child starts | `~/.local/state/recall/supervisor/loop.log` has `supervisor config "<path>" refused: <problem>`; fix that key. |

More: [Health check](docs/operator/setup.md#health-check),
[Secrets file states](docs/operator/setup.md#secrets-file-states).

## Caller declaration

A caller declares who it is with one of two global flags, by value or by
naming an environment variable that holds it:

```
recall query "release status" --principal work:U0EXAMPLE01
CALLER_ID=work:U0EXAMPLE01 recall query "release status" --principal-env CALLER_ID
```

- `CALLER_ID` is any name you choose. recall has no built-in variable name
  and never takes a caller from the environment unless `--principal-env`
  names the variable.
- Giving both flags is an error. An empty `--principal` value, or an unset
  or empty variable, declares nothing.
- `recall mcp-stdio` takes the same flags and forwards the declaration to
  `recall serve` on every request, only to the configured loopback port and
  never across a redirect. The model driving the MCP session never sees or
  sets it.
- In open mode (no connector instance configured) the flags are accepted and
  ignored.
- In a connector deployment, a declared bot's query, membership reads and
  status see only the conversations its poster is currently a member of,
  plus the grants and minus the denies in `visibility.yaml`; its status also
  shows its own Topic figures. The admin caller sees everything.
  No declaration is refused with `caller identity missing`. A declaration
  is refused with `caller not recognized` when it is none of these:
  - the poster ID of a known bot of a configured instance that is not gone;
  - the poster ID of a human listed in `visibility.yaml`'s `human_callers`.

  While `visibility.yaml` is absent, every non-admin query (message read) and
  membership read is refused with `visibility config missing`; poster reads
  are never refused, and status always answers.
- In a connector deployment only admin may annotate (`recall annotate`,
  `recall_annotate`): bots are read-only on messages. Every other caller,
  bots included, gets `admin caller required`. Annotations are readable and
  filterable (`--filter`) by every caller that can see the item. In open
  mode anyone may annotate.
- `enforce: false` in `visibility.yaml` turns enforcement off: every caller
  sees everything, and `recall query`, the poster and membership reads and
  `recall serve` print a warning on stderr while `recall status` shows
  `mode: disabled`. `recall annotate` still runs only as admin.
- The poster reads (`recall poster list`, `recall poster get`,
  `recall poster lookup` and their MCP tools) accept a declaration and ignore
  it in either mode: poster records are public, so they are never refused for
  who is asking.
- The operator acts as admin with `--principal-env`, naming a variable that
  holds the admin secret from recall's secrets file, to read everything, to
  see every conversation, the upgrade progress and the Topic totals in
  `recall status`, and to
  annotate. The admin secret
  never goes on the command line, so never use `--principal` for it.
- Topics: `recall topic add` and `recall_topic_add` store values under a key
  in a bot's own Topics, `recall topic remove` and `recall topic delete` (and
  the `recall_topic_remove` and `recall_topic_delete` tools) remove values and
  delete a Topic, and `recall topic usage` and `recall_topic_usage`
  read its Topic usage and limits; `recall topic get` and `list` (and the
  `recall_topic_get` and `recall_topic_list` tools) read its Topics back,
  `recall topic search` (and the `recall_topic_search` tool) finds its values
  by meaning by default, by words with `--mode lexical`, or by both with
  `--mode hybrid`. Semantic and hybrid pages count values without a current
  Topic model vector as `not_yet_searchable`; `recall serve` embeds new and
  pending values in the background with its resolved embedder. `recall topic alias-add` and
  `recall topic alias-remove` (and the `recall_topic_alias_add` and
  `recall_topic_alias_remove` tools) give a Topic more keys or take them away,
  `recall topic merge` (and `recall_topic_merge`) combines two Topics while
  keeping the into-Topic's display key, and `recall topic owners` lets admin
  list the bots that hold Topics. Add/remove accept up to 500 supplied values
  per call; alias add/remove accept up to 500 supplied aliases, counting
  duplicates. Keep raw text within 1 MiB too, and split larger lists into
  explicit, independently atomic calls. Delete and merge can affect larger
  Topics. Every Topic write reports its completion state; an unchanged repeat
  gives the same result when relevant state is unchanged. The stdio bridge
  retries each write once after connection loss with the same arguments and
  caller declaration. A bot sees
  only its own Topics. Except for `owners`, admin must
  name one bot with `--owner` (MCP `owner`). Every caller that is neither an
  accepted bot nor admin, and every call in open mode, gets
  `accepted caller identity required`.

  ```
  recall topic add "Example Person" "likes tea" --principal work:U0EXAMPLE01
  recall topic usage --principal work:U0EXAMPLE01
  f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
  ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
    recall topic usage --principal-env ADMIN_CALLER --owner work:U0EXAMPLE01
  ```

## Privacy and limits

Poster records are not private: poster existence, IDs, names, name history and
the bot and gone flags are returned to every caller alike by `recall poster
list`, `recall poster get`, `recall poster lookup` and their MCP tools,
whatever the caller declares, and visibility protects only message content and
conversation membership: `recall poster conversations` and `recall
conversation members` answer only within the caller's visible conversations.
Topics are private to their owner, and readable, modifiable and deletable by
admin.

In a connector deployment each declared bot sees only the conversations it is
a member of. This prevents inadvertent cross-bot visibility; it is not a
defence against a hostile bot. recall trusts the declaration it is given, so a
process that can choose its own declaration or read the operator's config can
claim another bot's identity and read what that bot sees, and read, write and
delete that bot's Topics. Give each bot its own MCP entry, in a config scope
only that bot loads.

`recall poster lookup` ranks names as they are when each page is served, so
paging through a lookup with `--cursor` can skip or repeat a poster whose
names change in the meantime; run the lookup again from the start if names
may have changed.

Query hits show the author name recorded when each message was ingested; for
backfilled messages that is the name at backfill time, not the name in use
when the message was posted.

For a Slack connector instance, replies to threads older than the thread-reply
horizon (`thread_horizon`, 30 days by default) are not tracked: the backfill
fetches every thread's replies once, and after that a new reply to a thread
older than the horizon reaches recall only if it is also sent to the channel.

For a Slack connector instance, edits and deletes of messages older than the
rescan window are never picked up. A trailing rescan re-reads the last
`rescan_window` (7 days by default) once per `rescan_period` (15 minutes by
default), so an edit or delete inside the window shows within the rescan
period plus one cycle (`cycle_interval`, 2 minutes by default): about 17
minutes at the defaults.

D (`thread_reread_window`) is the per-cycle thread re-read window: each cycle
picks up new replies in threads inside D, which is at most the horizon and
equal to it by default. Under the older band fallback, D is shorter than the
horizon, and a reply to a thread older than D is findable within the rescan period plus
one cycle, about 17 minutes at the defaults; threads inside the horizon are
still all followed.

## Release validation

After initial deploy, after every upgrade, and before any release:

```
make release-validate
```

Probes the embedding and chunking sidecars (fails fast within ~10 s if either
is unreachable), builds the `recall` binary, then runs the release-tagged
acceptance suite. Exit code zero means every release-tagged test passed.

## Suggested recency half-lives

> **These values are advisory only.** The `recall` service never applies
> recency bias automatically. Decay is applied only when the caller
> explicitly passes `--half-life-days` (CLI) or `half_life_days` (MCP).
> No per-source value is ever read or injected by the service
> itself.

| Source | Suggested starting half-life | Rationale |
|--------|------------------------------|-----------|
| Slack (active workspace) | 14 days | Most actionable signal is in the past two weeks; month-old conversations still matter and reach a quarter-weight at 28 days |
| Slack (quieter / archival workspace) | 60 days | Lower message volume means older threads remain relevant longer |

**How to choose a value:** a half-life of N days means a message from N
days ago scores at half the weight of an equally-similar message from
today. Use a shorter half-life when recency matters most (e.g., "what are
we working on right now?") and a longer one when historical coverage is
important. Omit the parameter entirely to disable recency bias and rank
purely by similarity.
