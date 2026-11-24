# Provisioning

Provisioning puts in place exactly what the two sidecars need, in this order:

1. [the embedding model](#step-1-embedding-model), into the recall-owned hub
   cache;
2. [the GPU attempt and proof](#step-2-gpu-attempt-and-proof), with the
   embedding binary on the system's CUDA runtime;
3. [a CUDA runtime of 12.8 or later](#step-3-cuda-runtime-only-if-step-2-failed),
   only if step 2 failed, then the GPU attempt and proof again;
4. [the chunking model](#step-4-chunking-model), as its split parts;
5. [a CUDA build of the chunker](provisioning-gpu.md#step-5-cuda-chunker-only-for-a-gpu-mode),
   only to run the chunker on a GPU (`chunker.device_mode` `dedicated` or
   `shared`), then the
   [chunker GPU proof](provisioning-gpu.md#chunker-gpu-proof).

The procedure is repeatable and idempotent: each step starts by checking
whether it is already done, and a finished step changes nothing when run
again. It reuses the sidecar binaries already on the host, except the CUDA
chunker step 5 fetches or builds, and leaves no archives and no build
intermediates. It is the only thing that downloads anything; starting a
sidecar never does. Step 5, the GPU proofs and the rules the steps follow
are in [Provisioning on the GPU](provisioning-gpu.md).

## Before you start

These GPU pre-checks and provisioning steps apply to deployments with
semantic search on. For deployments with semantic search off, use the
[Lexical-Only Deployment](lexical-only.md); it needs none of this
provisioning and works without a GPU, with a non-NVIDIA GPU, or with an
NVIDIA device under 8 GB.

Use the [Model Guide](model-guide.md) to choose models, the embedder batch
limit and chunker placement. Apply those settings in place of the examples
below before starting the sidecars.

The commands below use these placeholders. Replace them with absolute paths
on your host; they go into your own `supervisor.yaml`, never into a tracked
file. From the README, `<recall sidecar dir>` is `$SIDECARS`,
`<embedder binary>` is `$SIDECARS/bin/text-embeddings-router` and
`<chunker binary>` is `$SIDECARS/llama-b11026/llama-server`:

| Placeholder | What it is |
|-------------|------------|
| `<recall sidecar dir>` | A recall-owned directory for the models and, if fetched, the CUDA runtime. Put it outside the state directory and outside every checkout, on the filesystem that holds the state directory |
| `<embedder binary>` | The GPU build of TEI's `text-embeddings-router` already on the host (`embedder.binary`); the README's install step 3 shows which build fits which GPU and how to build it |
| `<chunker binary>` | llama-server already on the host (`chunker.binary`), such as llama.cpp's prebuilt CPU release archive (README install step 3). Step 5 replaces it with a CUDA build for a GPU mode |
| `<serve.state_dir>` | The supervised state directory (see [Supervised state directory](supervisor-operations.md#supervised-state-directory)) |
| `<log_dir>` | The supervisor's log directory (see [Logs](supervisor-operations.md#logs)) |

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
- recall is installed (see [Install](install.md)). If a respawn loop is
  already running, for example from the autostart entry, stop it first with
  `recall supervise stop`; step 2 starts it.
- Nothing listens on `embedder.port` or `chunker.port` (defaults `8080` and
  `8081`). The supervisor never launches a sidecar on a port another process
  holds (see [Port conflicts](supervisor-operations.md#port-conflicts)).
  Check each port:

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

If `<serve.state_dir>` already holds a database that recorded an
`embedding_model` other than `Qwen/Qwen3-Embedding-0.6B`, for example the
bare name `Qwen3-Embedding-0.6B` without the `<org>/` prefix, the first
supervised start treats this as a model change and re-embeds everything (see
the [upgrade runbook](upgrade-and-availability.md#what-a-model-upgrade-does)).
If the old database holds Topics (admin `recall topic owners` lists any),
keep it and accept the model upgrade, which keeps them. Use a fresh state
directory, or accept that upgrade knowingly. To keep the same state
directory but start with a fresh database, move the old one aside before the
first start, while no recall process runs: rename `recall.db`, and its
`recall.db-wal` and `recall.db-shm` when present, to a dated name in the
same directory, never deleting them:

```
for f in recall.db recall.db-wal recall.db-shm; do
  [ -e "<serve.state_dir>/$f" ] && mv -n -- "<serve.state_dir>/$f" "<serve.state_dir>/$f.aside-<date>"
done
```

Next, write [`model_config.yaml`](setup.md#2-model_configyaml) into the
state directory with the hub ID that `embedder.model_id` gets below, and
create `<recall sidecar dir>`:

```
mkdir -p <recall sidecar dir> <serve.state_dir>
echo 'embedding_model: Qwen/Qwen3-Embedding-0.6B' > <serve.state_dir>/model_config.yaml
```

Then fill in `supervisor.yaml` (see
[Supervisor config file](supervisor-config.md)) for the layout above. Leave
`embedder.runtime_lib_dir` and `embedder.device` unset, set the embedder's
dtype and batch arguments, and leave the chunker in its default `cpu` mode,
with its memory and thread caps (size `--threads` to your host). Step 5
moves it to a GPU:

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

## Disk pre-flight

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
deployment's owner first. Record each reading in the rollout notes, never in
a tracked file.

## Footprint and peak

| Item | Size on disk |
|------|--------------|
| Embedding model | about 1.2 GB |
| Chunking model | about 5.4 GB, in two parts |
| CUDA runtime | about 1 GB, only if step 3 fetched it |
| CUDA chunker | about 0.2 GB, only if step 5 installed it |
| Database | about 0.5 GB at 50,000 messages |
| Topics | additional space per owner; see [Topic disk footprint](topics-config.md#topic-disk-footprint) |
| Logs | at most 0.1 GB |

The CUDA runtime's archives (about 1 GB) exist only during step 3, beside the
embedding model and the extracted libraries: about 3.2 GB in all. The peak
added use is therefore the final footprint of the models and runtime: about
**7.6 GB with the CUDA runtime** and about **6.6 GB without**, before
database growth. A source build in step 5 adds about 5 GB on top of that
while it runs and leaves about 0.2 GB.

## Step 1: embedding model

Pre-flight: **9.8 GB** free.

The step is done when the model's `refs/main` exists; it is written last,
only after every file has arrived. Set the variables, then check:

```
model_id=Qwen/Qwen3-Embedding-0.6B
hub=<recall sidecar dir>/hub
repo="$hub/models--$(printf %s "$model_id" | sed 's#/#--#g')"
ls -l "$repo/refs/main"
```

If it is missing, download every file of the model's hub repo at the current
commit into the
[hub-cache layout](provisioning-gpu.md#hub-cache-layout), then write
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

The first command prints `40`. The second lists every file, dotfiles such as
`.gitattributes` included, under one directory named after the commit;
record that commit in the rollout notes. If a download was interrupted
before `refs/main` was written, remove the partial model by its exact path
and run the step again:

```
rm -rf -- "$repo"
```

## Step 2: GPU attempt and proof

Pre-flight: **8.6 GB** free.

The step is done when the [GPU proof](provisioning-gpu.md#gpu-proof) has
passed and is recorded.

1. Check that the embedder binary's CUDA libraries resolve on the system
   runtime, and none from a CUDA `compat` directory (see
   [No `compat` directory](provisioning-gpu.md#no-compat-directory)):

   ```
   env -i PATH=/usr/local/bin:/usr/bin:/bin ldd -r <embedder binary> | grep -E 'libcudart|libcublas|libcurand|compat|not found'
   ```

   Each of `libcudart.so.12`, `libcublas.so.12`, `libcublasLt.so.12` and
   `libcurand.so.10` must resolve to a path, no line may read `not found`,
   and no path may contain `compat`.
2. Take the "before" readings of the GPU proof while the embedder is not
   running (before the start below; when running the step again, after
   `recall supervise stop`): run plain `nvidia-smi`, and record how many
   lines `embedder.log` already holds. The log is appended to across
   launches, so the proof reads only the lines after this mark (0 when there
   is no log yet). Run the proof in the same shell, or note the value and
   set `embedder_log_mark` to it again:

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
   [GPU proof](provisioning-gpu.md#gpu-proof).

When the proof passes, record its evidence and go to step 4. When it fails:

- The embedder is `not_started` with a device reason: fix the cause the
  [supervisor block](health-checks.md#reading-the-supervisor-block) table
  names. A CUDA runtime does not help.
- The embedder (or the chunker) shows `port_conflict`: another process
  holds its port (see [Before you start](#before-you-start)). Stop a sidecar
  you started by hand, then run `recall supervise restart <sidecar>`. Never
  stop or kill a process you cannot identify as your own: tell the
  deployment's owner.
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
  and on a fetched 12.8+ runtime alike (see
  [Embedder arguments](supervisor-config.md#embedder-arguments)). Fix
  `embedder.args`, then run `recall supervise stop`, take step 2.2's
  "before" readings again, and run the start command; the supervisor reads
  its config only at start, so `recall supervise restart embedder` does not
  apply the change. Go to step 3 only if the error remains with those
  arguments.
- Otherwise, the embedder log shows `Using CPU instead` while status shows a
  device (see the [GPU proof](provisioning-gpu.md#gpu-proof)), or the
  embedder exits with a CUDA error, or step 2.1 found a library
  `not found`: go to step 3.

## Step 3: CUDA runtime (only if step 2 failed)

Pre-flight: **10.6 GB** free.

Skip this step when step 2 passed. It fetches a CUDA runtime of version 12.8
or later, without root, into the recall-owned
`<recall sidecar dir>/cuda-runtime`
([CUDA runtime fallback](provisioning-gpu.md#cuda-runtime-fallback)). Only
the four libraries the embedder needs are extracted, and the downloaded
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
`compat` line. Then set `embedder.runtime_lib_dir` in `supervisor.yaml`
(from the README, uncomment its step 5 line and stop here: its step 7
starts the supervisor):

```yaml
embedder:
  runtime_lib_dir: <recall sidecar dir>/cuda-runtime
```

The supervisor reads its config only at start, so restart it, taking step
2.2's "before" readings again (both `nvidia-smi` and `embedder_log_mark`)
between the stop and the start, then repeat step 2's
[GPU proof](provisioning-gpu.md#gpu-proof):

```
recall supervise stop
nvidia-smi
embedder_log_mark=$(wc -l 2>/dev/null < <log_dir>/embedder.log || echo 0)
~/.local/bin/recall-supervise-start
```

If the proof fails again, stop and tell the deployment's owner: the embedder
binary needs a
[rebuild](provisioning-gpu.md#rebuilding-the-gpu-embedding-binary), which is
operator-only.

## Step 4: chunking model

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

`chunker.model` already names the first part. Record the chunker log's line
count, then launch the chunker. While the supervisor started in step 2 is
still running, launch it at once instead of waiting for its next backoff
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

The chunker shows `waiting` while the model loads, then `running`. Then run
the [chunker's checks](setup.md#5-chunking-sidecar-chunker) to confirm it
started on the CPU with its caps.

## After provisioning

Run the [post-provisioning check](health-checks.md#post-provisioning-check):
all three children running, the embedder's identity equal to
`model_config.yaml`, and free space against the floor. Then run the
[drain run](drain-run.md), before any Slack connector is enabled. At its
full size it needs **9.81 GB** free; it has its own
[pre-flight](drain-run.md#pre-flight).
