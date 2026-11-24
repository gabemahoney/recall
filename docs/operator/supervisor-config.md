# Supervisor config file

The supervisor reads its launch parameters from `supervisor.yaml` at every
start. Running it is in [Supervisor operations](supervisor-operations.md);
its design is in the [supervisor architecture](../architecture/supervisor.md).

Location:

- `$XDG_CONFIG_HOME/recall/supervisor.yaml`
- `~/.config/recall/supervisor.yaml` when `XDG_CONFIG_HOME` is unset or empty

The file lives outside the [state directory](setup.md#1-state-directory)
and outside every checkout. It holds launch parameters only, never a secret.
Live, host-specific paths belong only in your own `supervisor.yaml`, never in
the repo, the template or the docs. Edits apply at the next supervisor
start; a running supervisor does not reload the file.

Before validating sidecar keys, the supervisor reads `semantic_search` from
`model_config.yaml` in the effective `serve.state_dir` and holds that value
until it stops. An absent switch or a missing, unreadable or invalid model
config counts as `on` for the supervisor; serve still applies its own
[strict model-config validation](setup.md#2-model_configyaml).

The repo ships a commented template, `deploy/supervisor.yaml`. `make install`
creates the config file from it when none exists and never overwrites an
existing one (see [Supervisor assets](install.md#supervisor-assets)), so edit
the installed copy. Its empty `embedder` and `chunker` values are refused
(`empty value`) even while off. Fill them in, or, with `semantic_search: off`
in the effective state directory's `model_config.yaml`, remove both sidecar
sections. Omitting sections does not turn the switch off.

## Keys

The five keys marked required while on must have a value in that mode.
While off, every `embedder.*` and `chunker.*` key may be omitted, including
either whole section. Every present value is still validated, including
empty placeholders. Other keys remain optional and take their defaults
when absent. Durations are Go duration strings such as `90s`, `10m` or
`1h30m`.

| Key | Format | Default |
|-----|--------|---------|
| `serve.state_dir` | Absolute path | recall's state-directory rules without a flag ([§1](setup.md#1-state-directory)): `RECALL_STATE_DIR`, otherwise the XDG data default |
| `serve.mcp_port` | Integer, 1-65535 | `7318` |
| `embedder.binary` | Absolute path of the embedding sidecar's executable | Required while on |
| `embedder.model` | Absolute path of the recall-owned hub cache root holding the embedding model | Required while on |
| `embedder.model_id` | Hub model ID, such as `Qwen/Qwen3-Embedding-0.6B`; never a local path (may not start with `/`, `.` or `~`); surrounding whitespace is trimmed. Must equal `embedding_model` in `model_config.yaml` when used (see [Model identity](provisioning-gpu.md#model-identity)) | Required while on |
| `embedder.port` | Integer, 1-65535 | `8080` |
| `embedder.device` | One GPU or MIG device UUID as `nvidia-smi -L` prints it: `GPU-<uuid>` or `MIG-<uuid>`. Checked against `nvidia-smi -L` at every embedder launch: an unlisted device holds the embedder back (`not_started`, see [Health checks](health-checks.md)) and is never replaced by another | None: at every embedder launch, the first MIG device `nvidia-smi -L` lists, else its first GPU |
| `embedder.runtime_lib_dir` | Absolute path of a CUDA runtime library directory; its own entries must include no `libcuda.so*` | None |
| `embedder.args` | List of extra arguments, one non-empty item each | None |
| `chunker.binary` | Absolute path of the chunking sidecar's executable | Required while on |
| `chunker.model` | Absolute path of the chunking model; for a split model, its first part | Required while on |
| `chunker.port` | Integer, 1-65535 | `8081` |
| `chunker.device_mode` | Where the chunker runs: `cpu`, `dedicated` (a GPU or MIG device of its own) or `shared` (the embedder's device). See [§5](setup.md#5-chunking-sidecar-chunker) | `cpu` |
| `chunker.device` | One GPU or MIG device UUID as `nvidia-smi -L` prints it, only with `chunker.device_mode` `dedicated`, and never the same as `embedder.device`. Checked against `nvidia-smi -L` at every chunker launch: an unlisted device, or one that overlaps the embedder's, holds the chunker back (`not_started`) and is never replaced by another | None: at every chunker launch, the first device that does not overlap the embedder's (see [Device rule](provisioning-gpu.md#device-rule)) |
| `chunker.runtime_lib_dir` | Absolute path of a CUDA runtime library directory; its own entries must include no `libcuda.so*` | None |
| `chunker.args` | List of extra arguments, one non-empty item each, holding no llama-server device flag (see below) | None |
| `readiness_bound` | Positive duration; sidecar readiness wait before serve's first launch, only while on | `5m` |
| `heartbeat_interval` | Positive duration | `10s` |
| `heartbeat_staleness` | Positive duration, greater than `heartbeat_interval` | 3 × the effective `heartbeat_interval` (`30s` with the default interval) |
| `log_dir` | Absolute path | `logs` inside the effective state directory |

The `serve.`, `embedder.` and `chunker.` keys sit under `serve:`,
`embedder:` and `chunker:` mappings; the other keys are top-level.
`serve.mcp_port` is the loopback port of the supervised `recall serve`'s MCP
surface (`--mcp-port`, see [Starting `recall serve`](serve.md)).
While on, `serve.mcp_port`, `embedder.port` and `chunker.port`, defaults
included, must all differ. While off, sidecar ports do not participate in
that check; any supplied port must still be an integer from 1 to 65535.

A filled-in `embedder` and `chunker` section, with `<...>` placeholders for
absolute paths on your host and the layout [provisioning](provisioning.md)
creates:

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

### Chunker arguments

The supervisor owns the chunker's device: it adds llama-server's
`--n-gpu-layers` itself and sets the chunker's `CUDA_VISIBLE_DEVICES` from
`chunker.device_mode` (see [§5](setup.md#5-chunking-sidecar-chunker)). So
`chunker.args` holds none of llama-server's device flags: `-ngl`,
`--gpu-layers`, `--n-gpu-layers`, `-dev`, `--device`, `-mg`, `--main-gpu`,
`-ts`, `--tensor-split`, `-sm` or `--split-mode`, as `<flag> <value>` or
`<flag>=<value>`. In `cpu` mode only, `--n-gpu-layers 0` (or `-ngl` or
`--gpu-layers` with `0`) and `--device none` (or `-dev none`) are accepted
and change nothing. Any other device flag is refused (see
[Refusal](#refusal)).

`chunker.args` caps the chunker's memory and threads:

- `--ctx-size 16384`: without it, llama-server sizes its context as the
  model's training context times its automatic slot count, tens of GB of
  memory for this model. Do not go below 16384. A chunking request larger
  than the context is refused (`request (<n> tokens) exceeds the available
  context size` in `chunker.log`); recall then splits it into smaller
  requests and logs it (see
  [Chunk and summary worker log lines](sidecars.md#chunk-and-summary-worker-log-lines)).
- `--parallel 1`: keeps the whole context in one slot.
- `--threads 8`: without it, llama-server can start one thread per CPU it
  detects, which in a VM or container may be the physical host's count.
  Size it to your host, well under its CPU count. It matters little in the
  GPU modes.

With these caps the chunker uses about 7 GB of RAM in `cpu` mode, or about
6 GB of its device's memory in a GPU mode.

### Embedder arguments

Choose a batch limit and placement with the [Model Guide](model-guide.md).

The `embedder.args` above are the ones to use for TEI's flashless GPU build
on a 24 GB device with the chunker in `cpu` or `dedicated` mode; `shared`
mode on a 24 GB device takes `"--max-batch-tokens", "4096"` instead (see
[§5](setup.md#5-chunking-sidecar-chunker)), which is below the
[Topic query deployment rule](topics-config.md#topic-query-deployment-rule).
With no `embedder.args`, TEI runs float16 at its default `--max-batch-tokens`
of 16384, and the embedder died at warm-up with `CUDA_ERROR_INVALID_VALUE`.
With `--dtype float32` at 16384 it ran out of memory
(`CUDA_ERROR_OUT_OF_MEMORY`). `--dtype float32` and `--max-batch-requests 1`
with a `--max-batch-tokens` from 2048 to 8192 pass warm-up; other
combinations were not tried. `--max-batch-requests 1` makes TEI embed one
request at a time, which lowers throughput.

`--max-batch-tokens` (N) sets the embedder's peak device memory, which grows
with the square of N. Size for warm-up and long-input peaks rather than
at-rest use. Measured with the other two arguments above:

| `--max-batch-tokens` | Embedder peak |
|---|---|
| 2048 | about 3.8 GB |
| 4096 | about 7 GB |
| 6144 | about 12 GB |
| 7168 | about 16 GB |
| 8192 | 19174 MiB during requests; 19142 MiB at warm-up |

The 8192 row records the embedder's device memory in two separate runs:
chunker `cpu`, and chunker `dedicated` on a second, non-overlapping device.
Both gave the listed peaks and 2694 MiB at rest on NVIDIA RTX PRO 6000
Blackwell Server Edition, MIG `1g.24gb` (24192 MiB), with
`Qwen/Qwen3-Embedding-0.6B`, TEI 1.9.4 and the system CUDA 12.6 runtime.
The chunker used Qwen2.5-7B-Instruct Q5_K_M, llama.cpp b11026 and the
[caps above](#chunker-arguments).

Each run returned 20 successful 1024-dimensional embeddings of a
24578-token input truncated to 8192. The request peak is the highest plain
`nvidia-smi` MIG-table reading whose full sample fell inside a successful
request window, separate from warm-up. These observations cover those
configurations and builds; repeat the
[peak proof](model-guide.md#long-input-peak-proof) on other hardware or builds.

N also caps each input at N tokens: TEI truncates longer inputs without
telling recall. Items and queries stay well under 4096 tokens; on one live
install about 6% of chunks exceed 4096 tokens and about 2% exceed 8192.
With `--max-batch-requests 1`, N does not slow inputs shorter than N, and on
that install 4096 embedded about 39% faster overall than 8192, because it
truncates the longest chunks. On any device, pick N so that its peak fits
beside whatever else uses the device, such as the chunker in `shared` mode.

## Refusal

When the file is missing or invalid the supervisor starts no child, writes
exactly one line, and exits non-zero:

```
supervisor config "<path>" refused: <problem>
```

`<path>` is the config file's path, quoted. `<problem>` is one fixed label
from the table below. The line never carries a configured value, a parser
message, or other text from the file. When a file has several problems, the
line reports the one that comes first in this table:

| `<problem>` | Meaning |
|-------------|---------|
| `file missing` | No file at the config path |
| `file unreadable` | The file exists but cannot be read |
| `not parsable as YAML` | The content is not YAML, repeats a key, or holds more than one document |
| `unknown key` | A key the schema above does not list |
| `value of the wrong type` | `serve`, `embedder`, `chunker` or the whole file is not a mapping; an `args` key is not a list or holds a list or mapping item; or another value is a list or mapping instead of a single value |
| `empty value` | A key with no value (`key:`, `null`, `~`, or blank text), or an empty `args` item |
| `required key missing` | While on, one of `embedder.binary`, `embedder.model`, `embedder.model_id`, `chunker.binary` or `chunker.model` is absent |
| `path not absolute` | A path key (`serve.state_dir`, `log_dir`, `embedder.binary`, `embedder.model`, `embedder.runtime_lib_dir`, `chunker.binary`, `chunker.model` or `chunker.runtime_lib_dir`) is a relative path |
| `port outside 1-65535` | `serve.mcp_port`, `embedder.port` or `chunker.port` is not an integer from 1 to 65535 |
| `malformed duration` | A duration key does not hold a Go duration string |
| `duration not positive` | A duration key is zero or negative |
| `embedder.model_id is a local path, not a hub model ID` | `embedder.model_id` starts with `/`, `.` or `~` |
| `embedder.device not a GPU or MIG UUID` | `embedder.device` is not exactly one `GPU-<uuid>` or `MIG-<uuid>` |
| `chunker.device not a GPU or MIG UUID` | `chunker.device` is not exactly one `GPU-<uuid>` or `MIG-<uuid>` |
| `chunker.device_mode not one of cpu, dedicated, shared` | `chunker.device_mode` holds another value |
| `heartbeat_staleness not greater than heartbeat_interval` | The effective `heartbeat_staleness` does not exceed the effective `heartbeat_interval` |
| `serve.mcp_port, embedder.port and chunker.port not distinct` | While on, two of the three effective ports are equal |
| `chunker.device set without chunker.device_mode dedicated` | `chunker.device` is set while the effective `chunker.device_mode` is `cpu` or `shared` |
| `chunker.device equals embedder.device; sharing the embedder's device is chunker.device_mode shared` | `chunker.device` and `embedder.device` name the same device, ignoring case |
| `chunker.args holds a device flag chunker.device_mode does not allow` | `chunker.args` holds a llama-server device flag (see [Chunker arguments](#chunker-arguments)) in `dedicated` or `shared` mode; in `cpu` mode, one other than `--n-gpu-layers 0` and `--device none` in any of their spellings, or a device flag with no value after it |
| `embedder.runtime_lib_dir directly holds a libcuda.so* entry` | An entry directly in `embedder.runtime_lib_dir` has a name starting `libcuda.so`; subdirectories are not looked at, and a directory that cannot be listed passes this check |
| `chunker.runtime_lib_dir directly holds a libcuda.so* entry` | The same check for `chunker.runtime_lib_dir` |

A file that passes every check above can still be refused when it omits
`serve.state_dir` and no default state directory resolves. The supervisor
then starts no child, writes this one line, and exits non-zero:

```
supervisor config "<path>": no default state directory resolvable; set serve.state_dir to an absolute path
```

Fix the named problem and start the supervisor again.

## Child environments

No child inherits the supervisor's environment. Each child's environment is
built from nothing and holds exactly the variables listed for it. A
passed-through variable is copied by its exact name, and only when it is set
and non-empty in the supervisor's environment. A derived variable is set by
the supervisor from `supervisor.yaml` or the launch. The supervisor reads
and passes no secret.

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
| `RECALL_SQLITE_COMPILE_CACHE_DIR` | Passed through ([private, trusted SQLite compilation cache](serve.md#sqlite-compilation-cache)) |

`RECALL_CONNECTOR_BASE_URL` (see [Starting `recall serve`](serve.md)) is
never passed, so supervised serve always calls the connectors' production
URLs. Supervised serve reads the Slack connector's user token from the
secrets file, never from its environment.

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
| `CUDA_VISIBLE_DEVICES` | Derived from `chunker.device_mode`. `cpu`: set and empty, which hides every CUDA device, so even a CUDA build of llama-server sees none (a Vulkan or SYCL build ignores it, see [§5](setup.md#5-chunking-sidecar-chunker)). `dedicated` and `shared`: the UUID of the device chosen from `nvidia-smi -L` for this launch (see [Device rule](provisioning-gpu.md#device-rule)). Always set: in a GPU mode with no usable device the chunker is not launched |

Only the sidecars get a library search path, each only its own
`runtime_lib_dir`. No child's library search path ever includes a CUDA
`compat` directory: nothing else can add one, and a `runtime_lib_dir` that
directly holds a `libcuda.so*` entry is refused (see [Refusal](#refusal)).
