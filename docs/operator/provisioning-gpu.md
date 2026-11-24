# Provisioning on the GPU

The GPU half of [provisioning](provisioning.md): the CUDA chunker step, the
proofs that each sidecar serves from the device the supervisor picked, the
rules the steps follow, and the operator-only rebuild of the embedding
binary. The placeholders are those of
[Before you start](provisioning.md#before-you-start).

## Step 5: CUDA chunker (only for a GPU mode)

Skip this step to keep the chunker in `cpu` mode. To run it on a GPU
(`chunker.device_mode` `dedicated` or `shared`, see the
[chunker](setup.md#5-chunking-sidecar-chunker)), `chunker.binary` must be a
CUDA build of llama-server. This step installs one in
`<recall sidecar dir>/llama-cuda`: llama.cpp's prebuilt CUDA archive where it
runs on the host, otherwise a build from source, without root. The step is
done when `<recall sidecar dir>/llama-cuda/llama-server` exists and its
libraries resolve (step 5.3). From the README, `<recall sidecar dir>` is
`$SIDECARS`. Set the variables. `<tag>` is a llama.cpp release tag, such as
the README's CPU build `b11026`:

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
   errors can name `GLIBC_2.38` or `GLIBCXX_3.4.32` as `not found`. Remove
   the archive's files and build from source (step 5.2):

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

   Build llama-server at the release tag, disabling the unused browser UI
   and ccache so no UI bundle is fetched or compiler cache left behind.
   On a host that is already serving, keep the build at low priority with
   a modest job count:

   ```
   (
     set -eu
     git clone --depth 1 --branch "$tag" https://github.com/ggml-org/llama.cpp "$src/llama.cpp"
     cmake -S "$src/llama.cpp" -B "$src/build" -G Ninja -DCMAKE_BUILD_TYPE=Release \
       -DGGML_CUDA=ON -DCMAKE_CUDA_ARCHITECTURES="$arch" \
       -DCMAKE_CUDA_COMPILER="$src/toolkit/bin/nvcc" -DCUDAToolkit_ROOT="$src/toolkit" \
       -DLLAMA_USE_PREBUILT_UI=OFF -DGGML_CCACHE=OFF \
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

   If a block fails, fix the cause, run `rm -rf -- "$src"`, and start this
   part again.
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

   Then set `chunker.runtime_lib_dir` to that directory (part 4). Never use
   a `compat` directory (see [No `compat` directory](#no-compat-directory)).
4. **Configure and start.** A first install from the README stops before
   this part: its step 5 `supervisor.yaml` has a trailing comment on
   `chunker.binary` and commented `device_mode` and `runtime_lib_dir` lines
   to set as below, and its step 7 starts the supervisor. Otherwise point
   `chunker.binary` at the CUDA build, set the mode, and remove any device
   flag from `chunker.args` (see
   [Chunker arguments](supervisor-config.md#chunker-arguments)):

   ```yaml
   chunker:
     binary: <recall sidecar dir>/llama-cuda/llama-server
     model: <recall sidecar dir>/chunker/qwen2.5-7b-instruct-q5_k_m-00001-of-00002.gguf
     device_mode: dedicated            # or shared on a host with one GPU
     # runtime_lib_dir: <recall sidecar dir>/cuda-runtime   # only if step 5.3 needed it
     args: ["--ctx-size", "16384", "--parallel", "1", "--threads", "8"]
   ```

   For `shared` on a 24 GB device, also set the embedder's
   `--max-batch-tokens` to 4096 (see the
   [chunker](setup.md#5-chunking-sidecar-chunker)).

   The supervisor reads its config only at start. Stop it, take the
   "before" reading of the device's memory while the chunker is not
   running, and start it again:

   ```
   recall supervise stop
   nvidia-smi
   ~/.local/bin/recall-supervise-start
   ```

   Wait for the chunker to show `running`, then run the
   [chunker's checks](setup.md#5-chunking-sidecar-chunker) 1 to 3 and the
   [chunker GPU proof](#chunker-gpu-proof). A `not_started` chunker names
   its reason in status (see
   [Reading the supervisor block](health-checks.md#reading-the-supervisor-block)).

The CUDA build also runs in `cpu` mode, with `--n-gpu-layers 0` and every
CUDA device hidden, as long as its CUDA libraries resolve. To move the
chunker back to the CPU, remove `chunker.device_mode` (or set it to `cpu`)
and restart the supervisor.

## GPU proof

The GPU proof shows that the embedder serves from the GPU device the
supervisor picked. Record all three checks as evidence in the rollout notes
(device UUIDs and readings never go into a tracked file). All three must
pass. It needs the "before" readings of
[provisioning step 2.2](provisioning.md#step-2-gpu-attempt-and-proof).

1. **The embedder log names CUDA.** `embedder.log`
   ([Logs](supervisor-operations.md#logs)) is appended to across launches,
   so read only the lines after `embedder_log_mark`. If it has rotated since
   (it holds fewer lines than the mark), the command reads `embedder.log.3`
   to `embedder.log` together from the last `Args {` line, which TEI writes
   at every launch.

   ```
   if [ "$(wc -l < <log_dir>/embedder.log)" -lt "$embedder_log_mark" ]; then cat <log_dir>/embedder.log.3 <log_dir>/embedder.log.2 <log_dir>/embedder.log.1 <log_dir>/embedder.log 2>/dev/null | tac | sed '/Args {/q' | tac; else tail -n +"$((embedder_log_mark + 1))" <log_dir>/embedder.log; fi \
     | grep -E 'Starting .* on Cuda|on Cpu|Could not find a compatible CUDA device|Using CPU instead'
   ```

   Exactly one line may appear, TEI's `Starting ... on Cuda` line. None
   means the launch did not get that far; more than one means the embedder
   was launched again since the mark, so check its restarts before taking
   the proof again. The line's `DeviceId(<n>)` is TEI's own handle, not a
   GPU or MIG index (it can read `DeviceId(1)` on `GPU 0, MIG device 0`):
   identify the device from status, as in check 2.

   The `on Cuda` line alone is not a pass, because warm-up can still fail.
   The lines after the mark must also show `Warming up model` and `Ready`,
   with no `Error`, `DriverError` or `CUDA_ERROR` line, and the embedder must
   stay `running`; a warm-up error means **the proof failed** (see
   [step 2](provisioning.md#step-2-gpu-attempt-and-proof)'s failure cases).
   `Downloading <file>` (read from the hub cache),
   `Could not find a Sentence Transformers config` and a truncation warning
   are normal.

   TEI's GPU build falls back to the CPU on its own when it finds no usable
   CUDA device (such as a MIG-enabled GPU with no MIG device), logging
   `Could not find a compatible CUDA device on host` and then
   `Using CPU instead`. Either line means **the proof failed**, even though
   status shows the embedder `running`.
2. **The selected device's used memory rises.** Find the device the
   embedder was launched on in status: the embedder's `DETAIL`
   `device <uuid> (GPU <i>, MIG device <j>)`, or in
   `recall status --state-dir <serve.state_dir> --json` the embedder's
   `device` object (`uuid`, `gpu_index`, `mig_device_index`). Confirm with
   `nvidia-smi -L` that this UUID is listed as `MIG ... Device <j>` under
   `GPU <i>`. Then run plain `nvidia-smi`. In its "MIG devices" table, read
   the row whose `GPU` column is `<i>` and whose `MIG Dev` column is `<j>`.
   Its used `Memory-Usage` must have risen, by roughly the model's size
   (about 1.2 GB) or more, compared with the reading taken before the
   embedder started. For a whole GPU (no `mig_device_index`) read GPU
   `<i>`'s `Memory-Usage` in the upper table instead.

   These `nvidia-smi` forms do not work in a pod that exposes the GPU as MIG
   devices, so the proof never uses them: `nvidia-smi --query-compute-apps`
   (it returns `[Insufficient Permissions]`), `--query-gpu=memory.used`,
   `-q -d MEMORY` and `-i <MIG-UUID>`.
3. **A test embed returns a 1024-dimensional vector.** This prints `1024`:

   ```
   curl -fsS http://127.0.0.1:<embedder.port>/embed -H 'Content-Type: application/json' -d '{"inputs":"recall GPU proof"}' \
     | python3 -c 'import json,sys; print(len(json.load(sys.stdin)[0]))'
   ```

### After a pod resume

After a [pod resume](setup.md#operator-only-steps) the embedder was launched
at boot, before any "before" reading could be taken, so take the proof
against its current launch:

- **The log.** Check 1 reads the current launch's lines from the last
  `Args {` line on, instead of from a mark. The command reads
  `embedder.log.3`, `embedder.log.2`, `embedder.log.1` and `embedder.log`
  together, oldest first, so it also finds the launch after the log rotated:

  ```
  cat <log_dir>/embedder.log.3 <log_dir>/embedder.log.2 <log_dir>/embedder.log.1 <log_dir>/embedder.log 2>/dev/null | tac | sed '/Args {/q' | tac \
    | grep -E 'Args \{|Starting .* on Cuda|on Cpu|Could not find a compatible CUDA device|Using CPU instead'
  ```

  The first line printed must be the `Args {` line. Its timestamp must be
  after the resume and just after the last `embedder: launched pid <pid>`
  line in `supervisor.log`, whose `<pid>` is the embedder's current PID
  (see [Supervised state directory](supervisor-operations.md#supervised-state-directory)).
  Judge the lines after it, and the launch's warm-up and `Ready` lines (run
  the command without the `grep` to see them), as check 1 does.
- **The device's memory.** With no reading from before the launch, the
  device's used memory in plain `nvidia-smi` must be at least roughly the
  model's size (about 1.2 GB), well above an idle device's: the MIG
  device's row in the "MIG devices" table, or for a whole GPU, its
  `Memory-Usage` in the upper table.
- **The test embed** is check 3, unchanged.

## Chunker GPU proof

In the `dedicated` and `shared` modes, the chunker GPU proof shows that the
chunker serves from the device the supervisor picked. Record its evidence as
for the embedder's proof. It needs a plain `nvidia-smi` reading taken while
the chunker was not running (step 5.4 takes it), except where noted after
the checks. llama-server may print no CUDA or offload line at its default
log level, so the proof never reads `chunker.log`: it reads the device from
status and `nvidia-smi`. All four checks must pass.

1. **Status names the device.** The chunker is `running`, with `DETAIL`
   `device <uuid> (GPU <i>[, MIG device <j>])`; in
   `recall status --state-dir <serve.state_dir> --json`, its `device_mode`
   and `device` object (`uuid`, `gpu_index`, `mig_device_index`). Confirm
   with `nvidia-smi -L` that this UUID is listed there. In `shared` mode it
   is the embedder's device. In `dedicated` mode it is not the embedder's
   device, not the GPU the embedder's MIG device belongs to, and not a MIG
   device of the GPU the embedder runs on whole.
2. **A `llama-server` process uses the device.** Plain `nvidia-smi`'s
   "Processes" table lists a `llama-server` process on GPU `<i>`, using
   roughly 6 GB with the caps in
   [Chunker arguments](supervisor-config.md#chunker-arguments). For a MIG
   device, the process's `GI ID` is the one the "MIG devices" table shows
   for GPU `<i>` and `MIG Dev` `<j>`. That device's used `Memory-Usage` (its
   row in the "MIG devices" table, or for a whole GPU its row in the upper
   table) has risen since the "before" reading by roughly those 6 GB in
   `dedicated` mode, and in `shared` mode by the chunker's and the
   embedder's together: about 9 GB at rest, and up to about 14 GB at the
   embedder's peak with `--max-batch-tokens 4096`.
3. **A completion runs.** A short warm-up request prints a number greater
   than 0, the tokens it generated, and the chunker stays `running`:

   ```
   curl -fsS http://127.0.0.1:<chunker.port>/completion -H 'Content-Type: application/json' -d '{"prompt":"recall GPU proof","n_predict":8}' \
     | python3 -c 'import json,sys; print(json.load(sys.stdin)["tokens_predicted"])'
   ```

4. **The caps hold.** `GET /props` prints `16384 1` (the
   [chunker's](setup.md#5-chunking-sidecar-chunker) check 3).

With no "before" reading, after a pod resume or a first install from the
README, check 2's device must use at least roughly 6 GB for the chunker,
about 9 GB at rest with the embedder in `shared` mode; the other checks are
unchanged.

## Provisioning rules

### Device rule

- At every embedder launch, the supervisor runs `nvidia-smi -L` and picks the
  first MIG device it lists, or its first GPU when it lists no MIG device.
- `embedder.device` overrides the pick with one GPU or MIG UUID. The
  override is used only when `nvidia-smi -L` lists it.
- An override `nvidia-smi -L` does not list, or a listing with no device,
  leaves the embedder `not_started` with the reason in status (see
  [Reading the supervisor block](health-checks.md#reading-the-supervisor-block)).
  It is never moved to another device; the supervisor checks again at each
  relaunch attempt, and serve starts degraded once `readiness_bound` expires.
- The supervisor never runs a CPU build of the embedder and never falls back
  to the CPU. TEI's own CPU fallback inside its process is caught by the
  [GPU proof](#gpu-proof).
- The chunker follows `chunker.device_mode`. In `cpu` mode no listing is
  taken. In the GPU modes, at every chunker launch the supervisor runs
  `nvidia-smi -L` once and first works out the embedder's pick from that
  listing by the rule above; when that fails, the chunker is held back with
  the embedder's reason.
  - `shared`: the chunker gets the embedder's pick.
  - `dedicated` with `chunker.device` set: that device, only if the listing
    names it and it does not overlap the embedder's pick.
  - `dedicated` without `chunker.device`: the first device that does not
    overlap the embedder's pick, taking the MIG devices in listing order,
    then the whole GPUs that have no MIG device. A GPU with MIG devices is
    never picked whole.

  Two devices overlap when they are the same device, or one is a MIG device
  of the other. Two MIG devices of one GPU do not overlap, so `dedicated`
  works on a host with two MIG devices of one GPU. A chunker that cannot be
  placed is `not_started` with the reason in status, like the embedder.
- No device UUID is written anywhere but your own `supervisor.yaml`, and
  only when you set an override.

### CUDA runtime fallback

The embedder binary runs first on the system's CUDA runtime (step 2). A
warm-up CUDA error after the `on Cuda` line is checked against
`embedder.args` first. Only if the failure remains does step 3 fetch a CUDA
runtime of 12.8 or later into a recall-owned directory, with only its four
libraries (`libcudart.so.12`, `libcublas.so.12`, `libcublasLt.so.12`,
`libcurand.so.10`) and no archives left behind. `embedder.runtime_lib_dir`
then points the embedder at it. The supervisor never fetches anything. If
the fetched runtime fails too, the binary is rebuilt on another machine, an
[operator-only step](#rebuilding-the-gpu-embedding-binary).

### No `compat` directory

No child's library search path ever includes a CUDA `compat` directory. A
`compat` directory holds a forward-compatibility `libcuda` that overrides the
host driver's own and breaks GPU start-up when the two do not match. The
supervisor gives only the sidecars a library search path, and only their own
`runtime_lib_dir` (`embedder.runtime_lib_dir`, `chunker.runtime_lib_dir`);
it refuses either when it directly holds a `libcuda.so*` entry (see
[Refusal](supervisor-config.md#refusal)). Never point a `runtime_lib_dir` at
a `compat` directory and never copy `libcuda.so*` into it.

### Model identity

- `embedding_model` in `model_config.yaml` equals `embedder.model_id` in
  `supervisor.yaml`: the embedding model's hub ID, such as
  `Qwen/Qwen3-Embedding-0.6B`, never a filesystem path.
- The supervisor passes `embedder.model_id` as the embedder's `--model-id`,
  and the embedder reports that value verbatim as `model_id` on `/info`. Its
  identity therefore stays the same wherever the hub cache sits.
- serve compares `embedding_model` with the reported identity byte for byte
  at start. A degraded start skips that compare, so the
  [post-provisioning check](health-checks.md#post-provisioning-check)
  compares them too.

### Hub-cache layout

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
[Child environments](supervisor-config.md#child-environments)), those lookups
fail locally and download nothing. Never write a stub
`sentence_*_config.json` into the cache to silence them: the embedder takes
`max_seq_length` from such a file, so a stub would silently cap the length
of embedded text.

## Rebuilding the GPU embedding binary

**Operator-only** ([operator-only steps](setup.md#operator-only-steps)).
Rebuild `embedder.binary`, the GPU build of the embedding server, only when
the GPU attempt fails on both the system CUDA runtime and a fetched runtime,
with the recommended
[`embedder.args`](supervisor-config.md#embedder-arguments). The rebuild needs
a machine with CUDA 12.8 or later and is never done on the deployment host.
Copy the new binary to the host, point `embedder.binary` at it, restart the
supervisor (`recall supervise stop`, then the start command) and repeat the
[GPU proof](#gpu-proof).

One user report (unvalidated here) built TEI v1.9.4 for CUDA 12.8 with only
`cuda-compiler-12-8`, `cuda-libraries-dev-12-8`, `cuda-cccl-12-8`,
`cuda-nvml-dev-12-8` and `cuda-driver-dev-12-8` from NVIDIA's apt repository
instead of `cuda-toolkit-12-8`. The
[runtime-only download](provisioning.md#step-3-cuda-runtime-only-if-step-2-failed)
cannot build TEI: it has no compiler or development files.
