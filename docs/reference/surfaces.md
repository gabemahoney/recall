# Surface Reference

The caller-facing reference for the two `recall` surfaces: the CLI and the MCP
tools, served over two transports, the stdio bridge and Streamable HTTP. Both
surfaces share one implementation: every operation runs through one core
package, and the bindings only parse arguments and render results.

recall is designed to be used by LLM agents, through a skill: agents call the
MCP tools directly, or invoke the CLI from a skill's shell commands. recall has
no other caller surface.

This file holds the parity rule and its exceptions, the CLI's global flags and
caller declaration, and status's supervisor block. Each command and its MCP
tool are documented together in one of these files:

| File | Contents |
|------|----------|
| [Query and annotate](query.md) | `recall query` / `recall_query`, `recall annotate` / `recall_annotate` |
| [Query results](query-results.md) | The query page, the result envelope, scores and the request id |
| [Fetch](fetch.md) | `recall fetch` / `recall_fetch`, full message text by ID and continuation Pieces |
| [Status](status.md) | `recall status` / `recall_status`, [Catch-Up](status.md#catch-up), connector deployment status |
| [Caller-scoped status](status-callers.md) | What status shows each caller, and the Topic block |
| [Poster records](posters.md) | `recall poster list`, `get` and `lookup` and their tools, name matching |
| [Conversation membership](membership.md) | `recall poster conversations`, `recall conversation members` and their tools |
| [Topics](topic-overview.md) | The Topic commands' shared rules, owners, the error catalogue, logging and write results |
| [Topic data](topic-data.md) | Keys, aliases, values, Topic input, caps and the embedding bounds |
| [Topic writes](topic-writes.md) | `add`, `remove`, `delete`, `alias-add`, `alias-remove`, `merge` and their tools |
| [Topic reads](topic-reads.md) | `get`, `search`, `list`, `usage`, `owners` and their tools, search modes, Topic pagination |
| [Connector deployments](connector-deployments.md) | The access gate, read scoping, disabled mode, admin, caller refusals, privacy and limits |
| [MCP tools](mcp.md) | Transports, what every tool shares, `recall mcp-stdio`, argument validation, internal errors |
| [Operator commands](operator-commands.md) | `recall serve`, `recall supervise`, `recall secrets check-exposure`, `recall install visibility-config` |
| [Shared pagination contract](pagination.md) | Page sizes, cursors, exclusivity, binding and budgets for every paged operation |

## Surface parity

CLI and MCP are co-equal: every capability has the same parameters, defaults,
validation and semantics on both, and a tool that mirrors a CLI command returns
exactly the bytes of the command's `--json` output: `recall_query` and
`recall_fetch` include the final newline; other tools omit it
([the rule](../architecture/engineering-best-practices.md#surface-parity)).
These are the documented exceptions, each with its rationale where it is
specified:

- **CLI state access.** Supported one-shot reads can use an existing read-only
  state directory under the [state-directory prerequisites](../operator/setup.md#1-state-directory).
  Topic reads take an owner lease, so Topic reads/writes and `annotate`
  still require write access. MCP clients use the resident service's state
  access; client filesystem permissions do not restrict those reads.
- **CLI-only commands.** [`recall serve`](operator-commands.md#recall-serve)
  hosts the MCP surface itself.
  [`recall supervise`](operator-commands.md#recall-supervise-cli-only) manages
  the processes that serve MCP.
  [`recall secrets check-exposure`](operator-commands.md#recall-secrets-check-exposure-cli-only-operator-only)
  reads the operator's secrets file, which a model must never be able to call.
  [`recall install visibility-config`](operator-commands.md#recall-install-visibility-config-cli-only-install-step)
  is an install step, not an agent operation.
  [`recall mcp-stdio`](mcp.md#recall-mcp-stdio) is the stdio transport of the
  MCP surface, not a capability of its own.
- **The caller declaration's carrier.** Global flags on the CLI, the
  `X-Recall-Principal` request header on MCP, never a tool argument, so the
  model driving an MCP session can never see or set its own identity
  ([Caller declaration](#caller-declaration);
  [recorded deviation](../architecture/engineering-best-practices.md#recorded-deviation-caller-declaration)).
- **`intent` on `recall_query`.** Required on fresh MCP calls and optional on
  the CLI, because only MCP has a machine-read schema that an agent reliably
  fills ([`recall_query`](query.md#recall_query);
  [recorded deviation](../architecture/engineering-best-practices.md#recorded-deviation-query-intent-requiredness)).
- **Tier 1 texts.** Argument errors belong to each binding: the CLI's flag
  parse texts (`cli_parse`, `cli_validation`) and MCP's
  [schema texts](mcp.md#argument-validation) (`mcp_schema`), with the
  missing-intent rejection an MCP handler class only. So an invalid
  `recall_query` mode is refused at the schema on MCP and by the core mode check
  on the CLI, and a `k` or `max_total` beyond the signed 64-bit range is a flag
  parse text on the CLI and a schema text on MCP
  ([Defaults and limits](pagination.md#defaults-and-limits)). Every later
  refusal is the same text on both.
- **Refusal prefixes.** The CLI prints `recall: <text>`. On MCP the caller,
  admin and Topic refusals are bare text, and every other error carries
  `<tool>: ` ([What every tool shares](mcp.md#what-every-tool-shares)).
- **CLI-only configuration refusals.** A one-shot `recall topic` call reads
  `topics.yaml`, and a one-shot `recall query` or `recall topic` call reads
  `RECALL_QUERY_LOG`, on every invocation and refuses when either is invalid;
  `recall serve` reads them at start and does not start on an invalid one
  ([`recall serve`](operator-commands.md#recall-serve)). Every other command
  behaves as without `topics.yaml`.
- **CLI input conveniences.** The Topic list writes' `--values-file` and
  `--aliases-file`, with standard input and U+0000 separation, have no MCP
  counterpart: there the array is the whole list
  ([Topic input](topic-data.md#topic-input)).
- **CLI presentation.** `--json` and the tables are rendering only; MCP returns
  the JSON.
- **MCP-only behaviour.** The [internal error](mcp.md#internal-errors) text,
  because a CLI invocation is its own process; the request size limit and the
  protocol revisions of the [transports](mcp.md#transports), where Streamable
  HTTP does not speak 2026-07-28 and the bridge does.

The [semantic-off status block and served modes](status.md#semantic-search-off)
and [message-query refusals](query.md#retrieval-mode) have the same contract
on CLI and both MCP transports. Serve/MCP holds the semantic-search switch
read at startup; one-shot `query`, `status` and `annotate` read it once per
invocation. An edit takes effect on the next one-shot call and after restart
for MCP. Missing, unreadable or invalid one-shot config counts as on; the
[switch reader](../architecture/semantic-search.md#semantic-search-switch)
defines the parsing rules.

## CLI (`recall`)

The binary is named `recall`. Three global flags apply to every subcommand,
with the exceptions noted:

| Flag | Notes |
|------|-------|
| `--state-dir <path>` | The state directory (overrides the `RECALL_STATE_DIR` environment variable). A value with any non-whitespace character is used as given. An empty or whitespace-only value, such as an unset variable in `--state-dir "$DIR"`, never falls back to `RECALL_STATE_DIR` or the default: the command refuses before it resolves, creates or writes anything, with `recall: --state-dir: empty value; give a state directory, or omit the flag to use RECALL_STATE_DIR or the default` on stderr (`cli_validation`), nothing on stdout, exit 1 and no `invocation_log` row. Every `recall supervise` action refuses the flag whatever its value (see [`recall supervise`](operator-commands.md#recall-supervise-cli-only)). These commands only print help or a script and do not check it: bare `recall`, the `recall poster`, `recall conversation` and `recall supervise` groups, and `recall help` and `recall completion`. The `recall secrets` and `recall install` groups print help too, but still refuse an empty value. |
| `--principal <id>` | Declares the caller's poster ID, such as `work:U0EXAMPLE01`. See [Caller declaration](#caller-declaration). |
| `--principal-env <VAR>` | Declares the caller by naming an environment variable that holds its poster ID or the admin secret. See [Caller declaration](#caller-declaration). |

### Caller declaration

A caller declares who it is with `--principal <id>` or `--principal-env <VAR>`.
These commands use the declaration: `recall query`, `recall fetch`,
`recall annotate`, `recall status`, the membership reads `recall poster conversations` and
`recall conversation members`, every `recall topic` subcommand, and
`recall mcp-stdio`, which forwards it. Every other command that accepts the
flags ignores them.

```
recall query "release status" --principal work:U0EXAMPLE01
CALLER_ID=work:U0EXAMPLE01 recall query "release status" --principal-env CALLER_ID
```

- **One of the two.** Giving both is a `cli_validation` rejection:
  `recall: --principal and --principal-env are mutually exclusive; declare the caller with one of them`.
- **Empty is nothing.** An empty `--principal` value, an empty variable name,
  or a variable that is unset or empty declares nothing.
- **Never implicit.** recall has no built-in variable name and never takes a
  caller from the environment on its own: `--principal-env` reads only the
  variable it names, and `CALLER_ID` above is any name the caller chooses.
- **Environment, not a query parameter.** The flags are allowed alongside
  `--cursor` and are never named in a
  [cursor-exclusivity](pagination.md#cursor-exclusivity) offender list.
- **Secrets only by name.** A declaration that is a secret, such as the
  admin secret, is given only with `--principal-env`, never with
  `--principal`: the command line is visible to other processes and is
  recorded in `invocation_log` when the command is rejected. `--principal`
  values are redacted there; values typed any other way are not (see the
  [evidence contract](../operator/query-log.md#the-invocation-log--evidence-contract)).
- **Refused by operator commands.** `recall serve`, `recall supervise` and
  `recall secrets` (each group and every subcommand) reject both flags as
  `cli_validation`, before doing anything:
  `recall: --principal and --principal-env declare a caller; recall serve, recall supervise and recall secrets do not accept them`.
  Their `--help` still lists the flags under Global Flags. The hidden
  install step
  [`recall install visibility-config`](operator-commands.md#recall-install-visibility-config-cli-only-install-step)
  rejects them with the same text.
- **Open mode ignores them.** Without connectors the flags are accepted and
  have no effect on any command, except that every `recall topic` call is
  refused in open mode, whatever the declaration (see [Topics](topic-overview.md)).
- **In a connector deployment** the declaration decides:
  - whether a message read or a membership read proceeds and what it sees,
    when enforcement is on (see
    [The access gate](connector-deployments.md#the-access-gate),
    [Read scoping](connector-deployments.md#read-scoping) and
    [Membership filtering](membership.md#membership-filtering)); with
    `enforce: false` (disabled mode) these accept and ignore it;
  - what `recall status` shows, in either mode and under a config problem
    (see [Caller-scoped status](status-callers.md#caller-scoped-status));
  - whether an annotate runs, in either mode and under a config problem:
    only admin may annotate (see [`recall annotate`](query.md#recall-annotate));
  - whether a Topic call acts for an owner or for admin, or is refused, in
    every mode, with `visibility.yaml` missing included, and under a config
    problem for admin only (see [Who the caller is](topic-overview.md#who-the-caller-is)).

On MCP the same declaration travels as the `X-Recall-Principal` request header
([What every tool shares](mcp.md#what-every-tool-shares)).

Two environment variables affect query behavior across every surface:

| Variable | Values | Default | Invalid value |
|----------|--------|---------|---------------|
| `RECALL_STATE_DIR` | path | See operator setup guide | — |
| `RECALL_QUERY_LOG` | `on`, `off` (trimmed, case-insensitive) | `on` (unset or empty = enabled) | `RECALL_QUERY_LOG="<raw>": unknown value (want "on" or "off")` — `recall serve` fails at startup; a one-shot `recall query` fails at invocation, and so does a one-shot `recall topic` command, after an invalid `topics.yaml`. |

`RECALL_QUERY_LOG` gates the query log: every executed query (and every
fresh-query refusal, apart from a
[config-problem refusal](connector-deployments.md)) is recorded to the
state-dir database, including the query text. `off` suppresses all capture
writes; the query still runs and returns a schema-identical response (the
page-level `request_id` is still minted). What is recorded, the privacy
implication, and how to inspect the log are in the
[Query log](../operator/query-log.md).
Topic calls are recorded too, with a companion row and never with values
([Topic query logging](topic-overview.md#topic-query-logging)). Poster reads,
membership reads and fetch are not queries and write no `query_log` rows
([Poster availability and logging](posters.md#poster-availability-and-logging),
[Membership availability and logging](membership.md#membership-availability-and-logging),
[Fetch availability and logging](fetch.md#availability-and-logging)).

The same gate governs rejection logging: caller-error rejections on both
surfaces are recorded to the `invocation_log` table, and `off` suppresses those
rows too. The two surfaces are at parity here:

- **Non-fatality is identical.** A failed or suppressed log write never changes
  the caller-visible outcome: the same error text, exit code and response
  bytes are returned whether or not the row was written. A read-only CLI
  destination adds the [dropped-row diagnostic](../operator/query-log.md);
  it does not change the rejection.
- **Row content is identical in shape.** Each row carries a timestamp, the
  surface, the rejection class, the raw input and the error text. Tool name is
  present on MCP rows only.
- **Some classes are single-surface, by design.** `cli_parse` and
  `cli_validation` exist only on the CLI; the missing-intent rejection is an MCP
  handler-validation class only. Each names a gate with no counterpart on the
  other surface.
- **Topic rows keep names only.** A Topic rejection records recall's own
  command, flag and property names and replaces every other token or value
  with `[redacted]`; Topic refusals write no `invocation_log` row.

The row schema, the closed set of rejection classes and the per-surface column
semantics are the
[invocation log's evidence contract](../operator/query-log.md#the-invocation-log--evidence-contract).

## Supervisor block

When a [supervisor](operator-commands.md#recall-supervise-cli-only) has written
its state to the queried state directory (`supervisor/state.json`),
[status](status.md) adds a supervisor block. When it has not, the block is
absent and the output is exactly the output described there, in both modes. One-shot `recall status` reads the
block straight from the state directory, so it shows the block even when
`recall serve` is down.

Table mode prints the block after everything else: a verdict line, then one
row per child when children are recorded. For example, with serve exited and
waiting to be relaunched:

```
PATH    STATE            REASON
query   operational      -
ingest  not_operational  no ingest source configured
supervisor: running, last heartbeat 2026-10-03T12:00:00Z
CHILD  STATE    RESTARTS_LAST_HOUR  LAST_EXIT                              DETAIL
serve  backoff  3                   exit status 1 at 2026-10-03T11:59:55Z  backoff 8s, next attempt at 2026-10-03T12:00:03Z
```

- The verdict line is `supervisor: <heartbeat>`, followed by
  `, last heartbeat <time>` when a beat is recorded and `, stopped at <time>`
  when a clean stop is recorded. An `unreadable` block prints only
  `supervisor: unreadable`.
- `LAST_EXIT` is the recorded exit description followed by ` at <time>`, or
  `-` when the child has not exited.
- `DETAIL` joins with `; `, in this order, the child's reason, serve's
  degraded start (`started degraded, not ready: <sidecar>[, <sidecar>]`),
  the embedder's device (`device <uuid> (GPU <i>[, MIG device <j>])`, the
  MIG part only for a MIG device) and its pending relaunch
  (`backoff <delay>, next attempt at <time>`); `-` when it has none of
  them.
- Times are RFC 3339 in the zone the supervisor recorded them in. The table
  prints whole seconds; the JSON carries each time at its full recorded
  precision (the supervisor records sub-second times), e.g.
  `2026-10-03T12:00:00.123456789Z`.

JSON shape (`--json`) for the same status:

```json
{
  "query": {
    "state": "operational"
  },
  "ingest": {
    "state": "not_operational",
    "reason": "no ingest source configured"
  },
  "supervisor": {
    "heartbeat": "running",
    "last_heartbeat_at": "2026-10-03T12:00:00Z",
    "children": [
      {
        "name": "serve",
        "state": "backoff",
        "restarts_last_hour": 3,
        "last_exit": {
          "at": "2026-10-03T11:59:55Z",
          "code": 1,
          "description": "exit status 1"
        },
        "backoff": {
          "delay": "8s",
          "next_attempt": "2026-10-03T12:00:03Z"
        }
      }
    ]
  }
}
```

With every child recorded, rows are sorted by name. For example, with the
chunker on the CPU, the embedder's port held by another program and serve
launched without it:

```
supervisor: running, last heartbeat 2026-10-03T12:00:00Z
CHILD     STATE          RESTARTS_LAST_HOUR  LAST_EXIT  DETAIL
chunker   running        0                   -          cpu
embedder  port_conflict  0                   -          port 8080 is held by a process this supervisor did not start; backoff 8s, next attempt at 2026-10-03T12:00:03Z
serve     running        0                   -          started degraded, not ready: embedder
```

The same children in JSON:

```json
"children": [
  {
    "name": "chunker",
    "state": "running",
    "restarts_last_hour": 0,
    "device_mode": "cpu"
  },
  {
    "name": "embedder",
    "state": "port_conflict",
    "reason": "port 8080 is held by a process this supervisor did not start",
    "restarts_last_hour": 0,
    "backoff": {
      "delay": "8s",
      "next_attempt": "2026-10-03T12:00:03Z"
    }
  },
  {
    "name": "serve",
    "state": "running",
    "restarts_last_hour": 0,
    "started_degraded": true,
    "missing_sidecars": ["embedder"]
  }
]
```

With every child running, the chunker on the CPU and the embedder launched
on the first MIG device of GPU 0:

```
supervisor: running, last heartbeat 2026-10-03T12:00:00Z
CHILD     STATE    RESTARTS_LAST_HOUR  LAST_EXIT  DETAIL
chunker   running  0                   -          cpu
embedder  running  0                   -          device MIG-<uuid> (GPU 0, MIG device 0)
serve     running  0                   -          -
```

The embedder's entry in JSON:

```json
{
  "name": "embedder",
  "state": "running",
  "restarts_last_hour": 0,
  "device": {
    "uuid": "MIG-<uuid>",
    "gpu_index": 0,
    "mig_device_index": 0
  }
}
```

A chunker launched in a GPU mode shows its device in the same form as the
embedder's, without the mode: on the second MIG device of GPU 0 in
`dedicated` mode its `DETAIL` is `device MIG-<uuid> (GPU 0, MIG device 1)`,
and its entry in JSON is:

```json
{
  "name": "chunker",
  "state": "running",
  "restarts_last_hour": 0,
  "device_mode": "dedicated",
  "device": {
    "uuid": "MIG-<uuid>",
    "gpu_index": 0,
    "mig_device_index": 1
  }
}
```

With semantic search off at supervisor startup, the two sidecar rows are:

```text
CHILD     STATE  RESTARTS_LAST_HOUR  LAST_EXIT  DETAIL
chunker   off    0                   -          semantic search is off
embedder  off    0                   -          semantic search is off
```

On both CLI JSON and MCP, an off child has only the existing fields `name`,
`state`, `reason` and `restarts_last_hour`. Off sidecars have no `last_exit`,
`backoff`, `device` or `device_mode`; serve has no `started_degraded` or
`missing_sidecars` while the supervisor's switch is off.

An unreadable state carries the verdict alone:

```json
"supervisor": {
  "heartbeat": "unreadable"
}
```

| Field | Meaning |
|-------|---------|
| `heartbeat` | The supervisor's liveness verdict, taken when status runs. `running`: no clean stop is recorded and the last beat is no older than the staleness recorded with it (`heartbeat_staleness`). `not_running`: the supervisor recorded a clean stop, the state records no beat, or its last beat is older than that staleness (a supervisor that died without stopping). `unreadable`: a state file exists but is corrupt, unreadable, of another schema version, or its read timed out or faulted; liveness is unknown. |
| `last_heartbeat_at` | Time of the last recorded beat. Absent when `unreadable` or no beat is recorded. |
| `stopped_at` | Time the supervisor recorded a clean stop. Absent unless one is recorded. |
| `children` | One entry per supervised child, sorted by `name`. Absent when `unreadable` or no child is recorded. |
| `children[].name` | The child's name: `serve`, `embedder` or `chunker`. |
| `children[].state` | `waiting` (launched or adopted, not yet ready), `running` (ready), `backoff` (exited, relaunch pending), `not_started` (not launched; see `reason`), `stopped` (stopped on purpose; not relaunched until the next start or restart), `off` (sidecar disabled by the supervisor's startup switch; stays off across stop), or `port_conflict` (a sidecar whose port a process the supervisor did not start holds; the sidecar is not launched and the holder is never signalled; never serve). |
| `children[].reason` | Why the child is in its state. For `off`: `semantic search is off`. For `not_started`: `supervisor starting`, `launch failed`, `waiting for the sidecars to become ready` (while on, serve held until both sidecars are ready or `readiness_bound` expires), or, when no device can be used (see [device selection](../architecture/supervisor.md#16-sidecar-children)), for the embedder and for a chunker in the `dedicated` or `shared` device mode: `embedder.device is not listed by nvidia-smi -L`, `nvidia-smi -L lists no GPU or MIG device`, `nvidia-smi -L could not be run` or `nvidia-smi -L output is not in the recognised format`; for a chunker in the `dedicated` mode also `chunker.device is not listed by nvidia-smi -L`, `chunker.device overlaps the embedder's device` or `nvidia-smi -L lists no GPU or MIG device besides the embedder's`. For `port_conflict`: `port <n> is held by a process this supervisor did not start`. Omitted when empty. |
| `children[].restarts_last_hour` | Relaunches in the trailing hour, as counted by the supervisor; `0` while off. Always present. |
| `children[].last_exit` | How the child's last process ended: `at`, then `code` (exit code) or `signal` (signal name), and `description`. Neither `code` nor `signal` is set when the exit status is unknown (an adopted child). Absent while off or when the child has not exited; the table shows `-`. |
| `children[].backoff` | The pending relaunch while the child is in `backoff`, or the next launch attempt while a sidecar launch is held back (`port_conflict`, or `not_started` with a hold-back reason): `delay` (Go duration string) and `next_attempt`. Absent otherwise. |
| `children[].started_degraded` | serve only: `true` when semantic search is on and serve's current process was launched before both sidecars were ready (`readiness_bound` expired first, or serve was relaunched while a sidecar was down). Absent otherwise. |
| `children[].missing_sidecars` | serve only: the sidecars not ready at that launch, in start order (`embedder`, `chunker`). Absent unless `started_degraded`. |
| `children[].device_mode` | chunker only: the `chunker.device_mode` its current process was launched in, `cpu`, `dedicated` or `shared`. The table shows `cpu` in `DETAIL`; for the GPU modes it shows the device instead. Absent while no chunker process is recorded (not yet launched, held back, in `backoff`, `stopped` or `off`), and for a chunker process adopted from a launch that recorded no mode, until it is relaunched; kept when the process is adopted. |
| `children[].device` | embedder, and chunker in the `dedicated` or `shared` device mode: the device its current process was launched on, chosen from `nvidia-smi -L` at that launch. `uuid` is the device's UUID as listed (`GPU-<uuid>` or `MIG-<uuid>`), `gpu_index` the index of its GPU, and `mig_device_index` the MIG device's index on that GPU, present only for a MIG device. Absent for a chunker in `cpu` mode and while no such process is recorded (not yet launched, held back, in `backoff`, `stopped` or `off`); kept when the process is adopted. |

Apart from the verdict, every field is copied from the recorded state; status
computes no ages or counts. The block never changes the `query` and `ingest`
states, and status still exits 0 whatever the supervisor state is.
