# Health checks

A healthy start is shown in [Health check](setup.md#health-check).

With `semantic_search: off`, status shows `semantic_search.state: off` and
the [off reason](availability.md#reason-strings). With a healthy database and
no upgrade, query is `operational` and `query_modes_served` is
`["browse", "lexical"]`, including in open mode. This is a valid chosen state;
an unavailable embedder while the switch is on still reports an outage.
See [Semantic search off](availability.md#semantic-search-off) for ingest
health and refusal precedence.

`catch-up: <done> of <total>` reports completed units against the episode
total; `catch-up: in progress` means counts are withheld. This progress is
informational, and its absence need not mean completion. See
[Catch-Up status](../reference/status.md#catch-up) for display conditions and
[Semantic Catch-Up](../architecture/semantic-search.md#semantic-catch-up) for
what it counts.

## Reading the supervisor block

Run `recall status --state-dir <serve.state_dir>`. A launched or adopted
child shows `waiting` until it answers its health check
([Children and start order](supervisor-operations.md#children-and-start-order)).
The fields shared by CLI JSON and MCP are in the
[supervisor block reference](../reference/surfaces.md#supervisor-block).

| Status shows | Meaning |
|---|---|
| `supervisor: running` | The supervisor is alive and beating |
| `supervisor: not_running, ... stopped at <time>` | Stopped on purpose (`recall supervise stop`, or a signal to the supervisor) |
| `supervisor: not_running, last heartbeat <time>` with no stop time | The heartbeat is stale: the supervisor died. The child rows show the last state it recorded, which nothing has checked since. The respawn loop relaunches it within 2 minutes. If it stays stale longer, read `loop.log` (see [Logs](supervisor-operations.md#logs)) for why, and run the start command in case no loop is running |
| embedder and chunker `STATE` `off`, `RESTARTS_LAST_HOUR` `0`, `LAST_EXIT` `-`, `DETAIL` `semantic search is off` | Semantic search was off at supervisor startup. Both rows stay off across stop. GPU loss while on instead retains the `not_started` device reasons below |
| A child's `LAST_EXIT` `exited while the supervisor was down (status unknown) at <time>` | At its start the supervisor found the child's recorded process gone, as after a pod resume. It relaunched the child under the restart backoff; nothing else is needed once the row reads `running` |
| A child's `LAST_EXIT` `status unknown: adopted at <time>` | The child was [adopted](supervisor-operations.md#relaunch-and-adoption) by a relaunched supervisor and later stopped; a supervisor that did not start a process cannot read its exit status |
| serve `not_started`, `DETAIL` `waiting for the sidecars to become ready` | serve is held until both sidecars are ready or `readiness_bound` expires |
| serve `DETAIL` `started degraded, not ready: <sidecar>[, <sidecar>]` | serve's current process was launched while the named sidecars were not ready. It serves what it can (with the embedder down, see [Query modes while the query path is down](availability.md#query-modes-while-the-query-path-is-down)) and recovers on its own once they are back |
| A child `backoff`, `DETAIL` `backoff <delay>, next attempt at <time>` | The child exited and waits to be relaunched (see [Relaunch and adoption](supervisor-operations.md#relaunch-and-adoption)) |
| A sidecar `port_conflict`, `DETAIL` `port <n> is held by a process this supervisor did not start; backoff ...` | Another program holds the sidecar's port (see [Port conflicts](supervisor-operations.md#port-conflicts)) |
| A child `not_started`, `DETAIL` `launch failed` | Its executable could not be started; `supervisor.log` has the error |
| embedder `not_started`, `DETAIL` `embedder.device is not listed by nvidia-smi -L; backoff ...` | `nvidia-smi -L` lists devices, but not the one `embedder.device` names. The embedder is not run on another device; fix or remove the key, or restore the device |
| embedder `not_started`, `DETAIL` `nvidia-smi -L lists no GPU or MIG device; backoff ...` | The driver lists no GPU or MIG device, whether or not `embedder.device` is set (conditions: [device selection](../architecture/supervisor.md#16-sidecar-children)) |
| embedder `not_started`, `DETAIL` `nvidia-smi -L could not be run; backoff ...` | `nvidia-smi` could not be found, failed or did not finish (conditions: [device selection](../architecture/supervisor.md#16-sidecar-children)). `supervisor.log` has the cause; for a non-zero exit it quotes `nvidia-smi`'s first output line |
| embedder `not_started`, `DETAIL` `nvidia-smi -L output is not in the recognised format; backoff ...` | The listing has a GPU or MIG line recall does not parse, such as the legacy `MIG-GPU-<uuid>/<gi>/<ci>` form (conditions: [device selection](../architecture/supervisor.md#16-sidecar-children)). `supervisor.log` names the line number and quotes the line |
| embedder `DETAIL` `device <uuid> (GPU <i>[, MIG device <j>])` | The device the embedder's current process was launched on, as `nvidia-smi -L` lists it. The operator's GPU proof matches the embedder's process against this device |
| chunker `DETAIL` `cpu` | The chunker's current process was launched in `cpu` mode: on the CPU, with `--n-gpu-layers 0` and every CUDA device hidden from it (an empty `CUDA_VISIBLE_DEVICES`) |
| chunker `DETAIL` `device <uuid> (GPU <i>[, MIG device <j>])` | The chunker's current process was launched in the `dedicated` or `shared` mode on this device. The [chunker GPU proof](provisioning-gpu.md#chunker-gpu-proof) matches its process against this device |
| chunker `running` or `waiting`, `DETAIL` `-` | The chunker's process was [adopted](supervisor-operations.md#relaunch-and-adoption) from a launch that recorded no device mode. `recall supervise restart chunker` relaunches it under `chunker.device_mode` |
| chunker `not_started` with one of the four embedder device reasons above | `chunker.device_mode` is `dedicated` or `shared`, and the embedder's device cannot be picked for the same reason; the chunker is not placed without it. Fix the cause as for the embedder |
| chunker `not_started`, `DETAIL` `chunker.device is not listed by nvidia-smi -L; backoff ...` | `dedicated` mode: `nvidia-smi -L` does not list the device `chunker.device` names. The chunker is not run on another device; fix or remove the key, or restore the device |
| chunker `not_started`, `DETAIL` `chunker.device overlaps the embedder's device; backoff ...` | `dedicated` mode: `chunker.device` is the embedder's device, a MIG device of it, or the GPU it is a MIG device of. Name another device, remove the key, or use `shared` mode |
| chunker `not_started`, `DETAIL` `nvidia-smi -L lists no GPU or MIG device besides the embedder's; backoff ...` | `dedicated` mode with no `chunker.device`: every listed device overlaps the embedder's. Use `shared` mode on a host with one GPU, with the `embedder.args` [§5](setup.md#5-chunking-sidecar-chunker) gives for it, or remove `chunker.device_mode` for the default `cpu` mode, then [stop and start the supervisor](supervisor-operations.md#start-stop-and-restart) |
| A child `stopped` | The child was stopped on purpose; it stays down until the next start |

## Post-provisioning check

With semantic search on, after [provisioning](provisioning.md), a model
upgrade or a pod resume, check three things. Replace `<embedder.port>` with
the configured port (default `8080`).

1. **Every child is running**, as in [Health check](setup.md#health-check),
   with the chunker's `DETAIL` matching `chunker.device_mode`.
2. **The embedder serves the configured model.** Both commands print the
   same hub ID, byte for byte
   ([Model identity](provisioning-gpu.md#model-identity)):

   ```
   curl -fsS http://127.0.0.1:<embedder.port>/info | python3 -c 'import json,sys; print(json.load(sys.stdin)["model_id"])'
   sed -n 's/^embedding_model: *//p' <serve.state_dir>/model_config.yaml
   ```

   A serve that [started degraded](supervisor-operations.md#children-and-start-order)
   skipped its own comparison. On a mismatch, correct `embedder.model_id` or
   `embedding_model`, then run `recall supervise stop` and the start command.
3. **Free space is at or above the 8 GB floor**
   ([Requirement B](../architecture/engineering-best-practices.md#requirement-b--pre-flight-disk-check-before-a-long-suite)):

   ```
   df -h <serve.state_dir>
   ```

   `Avail` should be at least `8.0G`. Report less to the deployment's owner;
   it stops nothing. Record the reading in the rollout notes, never in a
   tracked file.

## MCP attach check

A session reaches serve through
[`recall mcp-stdio`](../reference/mcp.md#recall-mcp-stdio). Status does not
report serve's MCP port, so first confirm serve listens on `serve.mcp_port`
(default `7318`); the `Process` column names `recall`:

```
ss -ltnp 'sport = :<serve.mcp_port>'
```

Then start a one-shot session from a new, empty directory no bot uses, with
`--strict-mcp-config` so it loads only this config. Keep the prompt right
after `-p` (the two list flags would swallow it) and stdin on `/dev/null`
(otherwise `claude -p` waits for piped input).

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
answer reports the query path `operational` and serve `running`. With
semantic search on, both sidecars are `running`; with it off at supervisor
startup, both are `off`, as [above](#reading-the-supervisor-block). Ingest is
`not_operational` (`no ingest source configured`) until an instance is
configured; then verify each bot as in
[Bot onboarding step 5](visibility.md#step-5-verify-from-a-neutral-directory).
`recall serve unavailable, retrying` means nothing answered on that port.

## Admin status check

**Operator-only** ([operator-only steps](setup.md#operator-only-steps)).
In a [connector deployment](connectors.md#a-connector-deployment-is-permanent),
status as admin shows a row for every conversation the connectors include,
with its fetched and stored counts and its lag. Run it as admin
([Admin through the CLI](secrets.md#admin-through-the-cli)):

```
f="${RECALL_SECRETS_FILE:-${XDG_CONFIG_HOME:-$HOME/.config}/recall/secrets.env}"
ADMIN_CALLER="$(sed -n 's/^admin_secret=//p' "$f")" \
  recall status --json --principal-env ADMIN_CALLER --state-dir <serve.state_dir>
```

1. **The caller is admin.** `caller.state` is `admin`; otherwise the value
   was not the admin secret or `admin_secret.state` is not `present`, and
   not every row is shown.
2. **Fetched equals stored.** Once a conversation's `backfill` is
   `complete`, its `fetched_count` equals its `stored_count` unless something
   was lost; recheck an `in_progress` row later.
3. **Lag shows freshness.** A `lag` that keeps growing on a conversation in
   use means its messages are not arriving.
4. **Request counts show the budget.** For each Slack instance and Credential
   key, compare `connectors[].credentials[].request_counts` with the
   [request budget](slack-connector.md#the-request-budget).
5. **Topic values become searchable.** With a resolved embedder,
   `topics.pending` drains; `topics.failed` values retry after backoff.
   During a model upgrade, watch
   [Topic phase progress](upgrade-and-availability.md#during-the-topic-re-embed-phase)
   instead. The targets are in
   [How Topics share the embedder](topics-config.md#how-topics-share-the-embedder).

The table form and every field are described in
[Caller-scoped status](../reference/status-callers.md#caller-scoped-status).
The check changes nothing.
