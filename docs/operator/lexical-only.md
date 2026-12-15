# Lexical-Only Deployment

Use this path on Linux x86_64 with no GPU, a non-NVIDIA GPU, or an NVIDIA
device with less than 8 GB of memory. It serves browse and lexical search
without an NVIDIA driver, CUDA, Rust, an embedder build, models or sidecar
binaries. Semantic and hybrid search are unavailable; see the
[availability and refusal rules](availability.md#semantic-search-off).

## Install

Use local Go 1.26.x, git, make and GNU coreutils (including `timeout`), plus
bash 5.1 or newer and util-linux's `flock` and `setsid` for the supervisor.
The MCP check below also uses Python 3. Keep `~/.local/bin` on `PATH`.

Start from a clean recall checkout at local `main`'s commit or an annotated
release tag, following the [install contract](install.md). In that checkout,
set these variables and install:

```sh
STATE="${RECALL_STATE_DIR:-${XDG_DATA_HOME:-$HOME/.local/share}/recall}"
CONFIG="${XDG_CONFIG_HOME:-$HOME/.config}/recall"
MCP_PORT=7320  # choose a free loopback port
make install RECALL_INSTALL_STATE_DIR="$STATE"
```

Install creates the supervisor assets and an empty `$STATE/visibility.yaml`
for a fresh deployment. Keep that file. Use the same shell and the same
`HOME` and XDG settings for the remaining commands, including stop/start.

## Configure before starting

For this fresh deployment, replace the installed supervisor template with
the following file. It has neither an `embedder` nor a `chunker` section:

```sh
cat > "$CONFIG/supervisor.yaml" <<EOF
serve:
  state_dir: "$STATE"
  mcp_port: $MCP_PORT
EOF
cat > "$STATE/model_config.yaml" <<'EOF'
semantic_search: off
EOF
```

Write the switch before starting: omitting sidecar sections alone does not
disable semantic search, and the template's empty sidecar placeholders are
invalid even while off. No `embedding_model` is required while off.
See [Supervisor config file](supervisor-config.md) for validation rules.

`serve.state_dir` is the supervised state directory; `--state-dir` does not
apply to `recall supervise`. The CLI and bridge below use that same state
directory, and the bridge uses the configured MCP port.

## Start and check health

```sh
~/.local/bin/recall-supervise-start
recall status --state-dir "$STATE"
recall status --state-dir "$STATE" --json
```

The start command returns before serve is ready. Recheck status until the
supervisor and serve are `running`, query is `operational`, the served modes
are `browse, lexical`, and semantic search is explicitly `off`. Each sidecar
must show `off`, `RESTARTS_LAST_HOUR` `0`, `LAST_EXIT` `-` and `DETAIL`
`semantic search is off`. Serve must have no `started_degraded` or
`missing_sidecars` marker. Status exiting 0 alone does not establish health.
The field definitions and remedies are in
[Health checks](health-checks.md#reading-the-supervisor-block) and the
[status reference](../reference/status.md#semantic-search-off).

In this fresh open-mode deployment, ingest is `not_operational` with
`no ingest source configured`. That is expected until you
[configure a connector](connectors.md); a configured connector's health
must instead be checked for its own errors.

Make an actual MCP `recall_status` call with this local client. It needs no
Claude login, external model service or runtime network access beyond
loopback:

```sh
timeout 30s python3 - "$STATE" "$MCP_PORT" <<'PY'
import json
import subprocess
import sys

bridge = subprocess.Popen(
    ["recall", "mcp-stdio", "--state-dir", sys.argv[1], "--mcp-port", sys.argv[2]],
    stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
)
def send(message):
    bridge.stdin.write(json.dumps({"jsonrpc": "2.0", **message}) + "\n")
    bridge.stdin.flush()

def call(request_id, method, params):
    send({"id": request_id, "method": method, "params": params})
    for line in bridge.stdout:
        reply = json.loads(line)
        if reply.get("id") == request_id:
            if "error" in reply:
                raise RuntimeError(reply["error"])
            return reply["result"]
    raise RuntimeError("bridge closed before answering")

try:
    call(1, "initialize", {"protocolVersion": "2025-11-25", "capabilities": {},
                           "clientInfo": {"name": "recall-health", "version": "1"}})
    send({"method": "notifications/initialized"})
    result = call(2, "tools/call", {"name": "recall_status", "arguments": {}})
    if result.get("isError"):
        raise RuntimeError(result)
    print(json.dumps(result["structuredContent"], indent=2))
finally:
    bridge.stdin.close()
    bridge.wait(timeout=5)
PY
```

Check the returned status for the same facts as the CLI above. The stdio
bridge forwards this call to the resident Streamable HTTP listener at
`http://127.0.0.1:$MCP_PORT`; both transports return the same tool result
([MCP transports and bridge](../reference/mcp.md#transports)). Initialization
or listing tools alone would not check serve.

`make release-validate` does not apply to this deployment: it validates
semantic retrieval against live sidecars. Use these CLI and MCP health
checks instead ([release-validation scope](serve.md#release-validation)).

## Resource use

Measured on Linux x86_64 with Go 1.26.10 in a container limited to four CPUs
and 16 GiB RAM, with no GPU or runtime networking beyond loopback. The
install and CLI/MCP checks above passed. The fresh open-mode database held
zero messages and chunks, with no connector configured. After those checks,
61 samples over 60 seconds observed an idle deployment with no client
requests, ingestion or retrieval queries.

RAM and CPU include serve, the supervisor, the installed respawn loop and
their live helper processes. Summed `/proc/PID/smaps_rollup` RSS averaged
**109.57 MiB** (108.84–110.21 MiB); PSS averaged **93.45 MiB**
(92.71–94.10 MiB). RSS counts shared pages in each process; PSS apportions
them. CPU used **0.37 CPU-seconds**, or **0.62% of one CPU**, from the
endpoint difference of `/proc/PID/stat` user/system ticks, including waited
helpers, at 10 ms resolution. These runtime figures exclude installation,
compilation and the measurement client.

At the end of the idle window, deployed files occupied **26.52 MiB logical**
and **26.55 MiB allocated**. Logical bytes by purpose:

| Files | Bytes |
|-------|------:|
| Installed binary and supervisor scripts in `~/.local/bin` | 26,953,246 |
| Supervisor/model/visibility config and autostart entry | 710 |
| State database, WAL and shared-memory files | 852,656 |
| Supervisor state and control records | 1,278 |
| Serve, supervisor and respawn-loop logs | 668 |

Disk counts use per-file sizes and allocated blocks × 512 bytes, before
shutdown. They cover this guide's config, state, control and log paths,
excluding directory metadata, source, image layers, Go module/build caches,
Go build telemetry and measurement artifacts. MiB means 1,048,576 bytes.
Scripts, the Dockerfile, logs and raw observations remain with the external
validation evidence. Corpus growth and active workloads need separate
measurement.

## Turn semantic search on or off

To turn it on, choose a configuration from the [Model Guide](model-guide.md),
obtain the [sidecar binaries](../../README.md#3-get-the-sidecar-binaries)
and prepare the models and runtime libraries from [provisioning](provisioning.md).
Perform its runtime proofs after enabling the switch and restarting below.
Fill in both sidecar sections in `$CONFIG/supervisor.yaml` using the
[config guide](supervisor-config.md). Set `semantic_search: on` in
`$STATE/model_config.yaml` and set `embedding_model` to the exact hub ID in
`embedder.model_id`. Apply the changes with a supervisor stop and start:

```sh
recall supervise stop
~/.local/bin/recall-supervise-start
```

Use the [post-provisioning checks](health-checks.md#post-provisioning-check)
for the enabled sidecars. A serve-child restart alone does not reload the
supervisor's config or switch.

If the configured model matches the database's recorded active model, or no
model is recorded, watch Catch-Up with `recall status --state-dir "$STATE"`
or MCP `recall_status`. The CLI table shows `catch-up: <done> of <total>`
for admin and open mode, or `catch-up: in progress` for other connector
callers. See the [status contract](../reference/status.md#catch-up) for JSON
and display conditions, and [caller visibility](../reference/status-callers.md#caller-scoped-status).
Semantic and hybrid queries are available once the embedder is up, with
partial semantic results while Catch-Up runs.

A missing Catch-Up line alone proves neither completion nor that all
semantic work has ended; use [Health checks](health-checks.md) to interpret
progress and outages. The [Catch-Up boundaries and lifecycle](../architecture/semantic-search.md#semantic-catch-up)
include a limit: a cancelled model upgrade's vector-deletion pass can make a
live Topic value outstanding again until it is re-embedded.

If you chose a model different from the recorded one, follow the
[model upgrade runbook](upgrade-and-availability.md#what-a-model-upgrade-does).

To turn it off, set `semantic_search: off` in `$STATE/model_config.yaml`,
then run the same stop/start commands and repeat this guide's health checks.
Turning off during Catch-Up keeps its progress; the next on-start resumes
it and includes work stored meanwhile.
Turning off itself deletes nothing: stored messages, chunks and vectors
stay. Edit/delete propagation and Topic clean-up still run; see the
[semantic-search switch](../architecture/semantic-search.md#semantic-search-switch)
for its retained workers and data behavior.
