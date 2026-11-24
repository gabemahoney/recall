# Model Guide

Choose a configuration by the memory available on each NVIDIA device, then
install and prove it below. For no GPU, a non-NVIDIA GPU, or an NVIDIA
device below 8 GB, use the [Lexical-Only Deployment](lexical-only.md).
Below 8 GB you may still [choose your own models and settings](#overrides).

## Find your GPU Class

```sh
nvidia-smi --query-gpu=name,memory.total,compute_cap --format=csv
nvidia-smi -L
```

The first command gives the GPU model, whole-device memory and compute
capability. Use the architecture-to-TEI-build table in
[README install step 3](../../README.md#3-get-the-sidecar-binaries) to choose
the embedder binary. With MIG enabled, use each slice's memory from its
profile name in `nvidia-smi -L`, not its parent's total. Count each usable
MIG slice as one device; do not also count its parent GPU.

The classes are 8 GB, 12–16 GB, 24 GB, 40–48 GB, and 80 GB and up.
Use the lower class between bands, for example 24 GB for a 32 GB device.
Subtract memory needed by other workloads before choosing a class. For different-sized devices, use a class both
selected devices can support.

## Suggestions

Every row uses these models:

- Embedder: `Qwen/Qwen3-Embedding-0.6B`, both `embedder.model_id` and
  `embedding_model`; `embedder.model` is its provisioned hub cache root.
- Chunker: `Qwen2.5-7B-Instruct`, Q5_K_M GGUF in two split parts;
  `chunker.model` points to `qwen2.5-7b-instruct-q5_k_m-00001-of-00002.gguf`.

For each row, set `embedder.args` to
`["--dtype", "float32", "--max-batch-tokens", "N", "--max-batch-requests", "1"]`,
replacing `N` with its batch-token limit. Use the
[chunker argument caps](supervisor-config.md#chunker-arguments) in every
mode. The [embedder memory figures](supervisor-config.md#embedder-arguments)
explain peak versus at-rest use and the throughput/truncation trade-off.

| GPU Class | Devices | N | `chunker.device_mode` | Topic trade-off ([rule](topics-config.md#topic-query-deployment-rule)) | Evidence | Install/proof |
|---|---|---:|---|---|---|---|
| 8 GB | One | 2048 | `cpu` | Queries over 2048 tokens refused; values over it fail | Estimate | [Steps](#install-and-prove) |
| 8 GB | Two or more | 2048 | `dedicated` | Queries over 2048 tokens refused; values over it fail | Estimate | [Steps](#install-and-prove) |
| 12–16 GB | One | 4096 | `cpu` | Queries over 4096 tokens refused; values over it fail | Estimate | [Steps](#install-and-prove) |
| 12–16 GB | Two or more | 4096 | `dedicated` | Queries over 4096 tokens refused; values over it fail | Estimate | [Steps](#install-and-prove) |
| 24 GB | One | 8192 | `cpu` | Meets the rule | [Measured](supervisor-config.md#embedder-arguments): NVIDIA RTX PRO 6000 Blackwell Server Edition, MIG `1g.24gb` | [Steps](#install-and-prove) |
| 24 GB | Two or more | 8192 | `dedicated` | Meets the rule | [Measured](supervisor-config.md#embedder-arguments): NVIDIA RTX PRO 6000 Blackwell Server Edition, MIG `1g.24gb` | [Steps](#install-and-prove) |
| 40–48 GB | One | 8192 | `shared` | Meets the rule | Estimate | [Steps](#install-and-prove) |
| 40–48 GB | Two or more | 8192 | `dedicated` | Meets the rule | Estimate | [Steps](#install-and-prove) |
| 80 GB and up | One | 8192 | `shared` | Meets the rule | Estimate | [Steps](#install-and-prove) |
| 80 GB and up | Two or more | 8192 | `dedicated` | Meets the rule | Estimate | [Steps](#install-and-prove) |

`dedicated` uses a distinct device that does not overlap the embedder's;
`shared` uses the embedder's device. See the
[device rule](provisioning-gpu.md#device-rule) for whole-GPU/MIG overlap.
Measured labels apply only to the named GPU/MIG profile and the linked
builds and settings. The other eight Suggestions are estimates.

On one 24 GB device, the CPU/8192 Suggestion preserves longer inputs. The
existing [shared/4096 alternative](setup.md#5-chunking-sidecar-chunker)
remains valid: it accelerates chunking but truncates more embedding inputs
and has the linked Topic trade-off.

## Install and prove

1. Follow [provisioning](provisioning.md), including its pre-checks, disk
   pre-flight and model downloads. Use your row's `embedder.args` instead
   of the examples' batch-token limit, before the first start. Choose
   `embedder.device` explicitly if the default would select another device.
2. Apply your row's `chunker.device_mode`. For `cpu`, keep the CPU binary
   and omit `chunker.device`. For `dedicated` or `shared`, follow
   [CUDA chunker provisioning](provisioning-gpu.md#step-5-cuda-chunker-only-for-a-gpu-mode).
   Only `dedicated` may set `chunker.device`; choose a non-overlapping device.
   Keep the [chunker caps](supervisor-config.md#chunker-arguments).
3. Stop and start the supervisor after config edits, as provisioning
   describes. When enabling an off deployment, follow
   [turning semantic search on](lexical-only.md#turn-semantic-search-on-or-off),
   including its switch and Catch-Up steps.
4. Pass the [embedder GPU proof](provisioning-gpu.md#gpu-proof), the
   [chunker checks](setup.md#5-chunking-sidecar-chunker), and, in either GPU
   mode, the [chunker GPU proof](provisioning-gpu.md#chunker-gpu-proof).
   Then run the [long-input peak proof](#long-input-peak-proof) below and
   the [post-provisioning check](health-checks.md#post-provisioning-check).

### Long-input peak proof

Run this after readiness, with other requests paused and both sidecars
resident. Use the GPU proof's status/device mapping and `nvidia-smi -L` to
identify the embedder's row: GPU index in the upper table for a whole GPU,
or GPU index plus MIG device index in the MIG table. In `dedicated` mode,
also identify the chunker's separate row. Keep raw logs, device identities
and readings outside the checkout.

In a first terminal, start repeated **plain `nvidia-smi`** sampling before
the embed. Replace the output path with a new file outside the checkout.
The sampling period includes `nvidia-smi`'s run time, not just the sleep.
Each sample has Unix start/end timestamps so it can be matched to a request:

```sh
python3 -u - <<'PY' > /absolute/path/device-memory.log
import subprocess
import time

while True:
    start = time.time()
    sample = subprocess.check_output(["nvidia-smi"], text=True)
    print(f"sample {start:.6f} {time.time():.6f}")
    print(sample, flush=True)
    time.sleep(0.05)
PY
```

Let it capture several idle samples. In a second terminal, replace the port,
limit and output path below. The script verifies the configured limit with
`/info`, counts the long input with the running model's `/tokenize`, then
embeds it 20 times sequentially. TEI truncates it to the selected limit;
making the text longer does not increase the peak beyond that limit.
The [TEI tokenizer API](https://github.com/huggingface/text-embeddings-inference/blob/v1.9.4/router/src/http/server.rs#L1384-L1433)
returns one token list per input.

```sh
python3 -u - 'http://127.0.0.1:<embedder.port>' <max-batch-tokens> <<'PY' > /absolute/path/long-embed.log
import json
import sys
import time
import urllib.request

endpoint, limit = sys.argv[1], int(sys.argv[2])
def request(path, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(endpoint + path, data=data,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=120) as response:
        return json.load(response)

info = request("/info")
assert info["max_input_length"] == limit, info
text = "recall memory proof " * limit
tokens = request("/tokenize", {"inputs": text, "add_special_tokens": True})[0]
assert len(tokens) >= limit, len(tokens)
print(f"input_tokens={len(tokens)} limit={limit}", flush=True)
for attempt in range(1, 21):
    print(f"begin {attempt} {time.time():.6f}", flush=True)
    vectors = request("/embed", {"inputs": text, "truncate": True})
    assert len(vectors) == 1 and len(vectors[0]) == 1024
    print(f"end {attempt} {time.time():.6f} dimension=1024", flush=True)
PY
```

Stop the sampler with Ctrl-C after requests finish. Require successful
1024-dimensional responses **and a captured active-request peak** in the
selected row, above its idle baseline. Match samples whose start/end fall
inside a request's begin/end window; record the highest used memory.
Compare with the [peak figures](supervisor-config.md#embedder-arguments),
allowing for shared placement and other resident allocations. An idle
reading after completion, or warm-up alone, does not prove this step.

If all samples missed the transient, retry once with 100 sequential requests
(`range(1, 101)`), keeping the input and settings unchanged. A full sample
must still fit inside one request; more requests cannot fix a shorter
request window. If no active peak is captured, mark the proof inconclusive;
do not label the Suggestion measured. An error,
restart or out-of-memory event fails the proof. Record the config, model
revision, input-token count, request windows and memory log with the other
GPU proof evidence. A measured label names only GPU model and MIG profile
(or whole GPU), never a host or device UUID.

## Overrides

You may choose other models, placement or limits and repeat the install and
proof steps. recall does not check whether they fit in memory; a sidecar
that cannot run remains unavailable. These existing checks still apply:

- Vectors must have 1024 dimensions; other dimensions trigger
  [startup refusal, case (iv)](setup.md#four-startup-refusal-cases).
- The configured and served model identities must match the
  [model-identity rule](provisioning-gpu.md#model-identity). Changing an
  existing database's embedding model follows the linked upgrade procedure.
- Chunker placement and device flags must follow
  [Chunker arguments](supervisor-config.md#chunker-arguments).

Installing a Suggestion does not turn semantic search on. Use the explicit
[switch and restart procedure](lexical-only.md#turn-semantic-search-on-or-off).
