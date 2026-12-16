# Operator commands

The resident service and the CLI-only operator commands. Every other
subcommand is one-shot, except two long-lived ones: the
[`recall mcp-stdio`](mcp.md#recall-mcp-stdio) bridge, which forwards tool calls
to `recall serve` and runs no service of its own, and `recall supervise run`,
which runs no service itself but keeps `recall serve` and, when semantic
search is on, its two sidecars (the embedder and the chunker) running.

## `recall serve`

```
recall serve [--state-dir <path>] [--mcp-port <port>] [--log-level <level>]
```

Starts the resident process: the MCP surface, one cycle loop per enabled
connector instance in `connectors.yaml` (see the
[`connectors.yaml`](../operator/connectors.md)),
and, when [semantic search is on](../operator/lexical-only.md#turn-semantic-search-on-or-off),
the background chunk and embed workers. It is the only subcommand that runs
the resident service.

| Flag | Default | Notes |
|------|---------|-------|
| `--state-dir` | See operator setup guide | Overrides `RECALL_STATE_DIR` |
| `--mcp-port` | `7318` | TCP port for the MCP Streamable HTTP surface. The bind host is hard-coded to `127.0.0.1`; no flag can move it off-loopback. |
| `--log-level` | `info` | Accepted and ignored: it does not change serve's logging. |

**Startup refusal on config.** When `connectors.yaml` is invalid, or missing
while the database holds connector instance data, when `visibility.yaml` is
invalid, or when the two break the cross-file rule (`cycle_interval` not less
than `membership_max_age`), serve refuses to start before it writes anything:
one stderr line naming the file and the problem, never a value from the file,
and exit 1:

```
recall: connectors config "<state-dir>/connectors.yaml" invalid: unknown key (key instances[0], line 4)
recall: visibility config "<state-dir>/visibility.yaml" invalid: malformed poster ID (key grants, line 2)
```

The text after `recall: ` is the config-problem text of
[the access gate](connector-deployments.md#the-access-gate). A connector
deployment without `visibility.yaml` is not a config problem: serve starts and
refuses non-admin reads with `visibility config missing`.

An invalid `topics.yaml` also stops serve before it writes anything, with one
stderr line and exit 1, without contacting the embedder:

```
recall: topics config "<state-dir>/topics.yaml" invalid: not positive (key max_topics, line 1)
```

This is not an access-gate text. The `recall topic` commands read
`topics.yaml` on every call and fail on an invalid file with the same line;
`recall status` does not report it, and every other command behaves as without
the file. Serve checks `connectors.yaml`, then `visibility.yaml`, then
`topics.yaml`, then `model_config.yaml`, and prints only the first problem. The
caps, problem texts and line rules are in the
[`topics.yaml`](../operator/topics-config.md).

**Disabled-mode warning.** In disabled mode (`enforce: false` in a valid
`visibility.yaml` of a connector deployment) every start writes one stderr line:

```
recall serve: visibility enforcement is disabled (enforce: false in visibility.yaml): every caller sees everything
```

**Restart rule.** Serve reads `connectors.yaml`, `visibility.yaml` and
`topics.yaml` once, at start, and keeps what it resolved until it stops, so an
edit to or deletion of any of them reaches serve only after a restart. One-shot
CLI commands, the `recall topic` commands included, apply it on their next
invocation.

## `recall supervise` (CLI-only)

```
recall supervise run
recall supervise stop
recall supervise restart <child>
```

Operator commands for recall's supervisor, which keeps `recall serve` and
the enabled sidecars running. `run` supervises in the foreground until
stopped; `stop` stops the supervisor and every process it started and keeps
them stopped until the next start or boot; `restart <child>` stops one child (`serve`,
`embedder` or `chunker`) and launches it again at once, leaving the others
running. An `off` sidecar cannot be restarted. The running supervisor's
recorded state decides this: apply a switch edit by stopping and starting
the supervisor, as in [Start, stop and restart](../operator/supervisor-operations.md#start-stop-and-restart).
Launch parameters come from `supervisor.yaml`, not flags. Start order,
the readiness bound, port conflicts, the children's environments and logs are
in [Supervisor operations](../operator/supervisor-operations.md).
What status shows of it is the [supervisor block](surfaces.md#supervisor-block).
`stop` also cancels a pending restart of `recall-supervise.service` when the
user manager is reachable and that unit is loaded. It signals the recorded
supervisor before making either manager call. It works as before when
the manager or loaded unit is absent; a manager refusal is an error after
ordinary process cleanup, with the stop marker retained.

**Rationale for CLI-only surface:** the supervisor manages the processes that
serve MCP, so it cannot itself be an MCP tool, and it is an operator command,
not an agent capability.

| Invocation | Outcome | Exit |
|------------|---------|------|
| `recall supervise` | Prints the group's help | 0 |
| `run`, stopped by `stop`, `SIGTERM` or `SIGINT` | Stops every child, serve first; no output | 0 |
| `run`, `supervisor.yaml` missing or invalid | The config refusal line alone on stderr (see [Refusal](../operator/supervisor-config.md#refusal)); starts nothing | 1 |
| `run`, another supervisor running | `recall: supervise run: another recall supervisor is already running; nothing started` | 1 |
| `run`, stop marker set | The stop-marker refusal naming the marker's path (text in [Control directory and stop marker](../operator/supervisor-operations.md#control-directory-and-stop-marker)); starts nothing | 1 |
| `stop` | stdout: `supervisor (pid <n>) stopped` or `no supervisor was running`; one line per child it stopped itself (children left by a supervisor that died, stopped serve first, then the chunker, then the embedder); then `stop marker set; nothing is relaunched until the next start` | 0 |
| `stop`, a process could not be stopped or the loaded user unit refused its stop request | `recall: supervise stop: <reason>`, after any lines for what it did stop | 1 |
| `restart <child>`, enabled (`serve`, `embedder` or `chunker`) | stdout: `<child> restarted: pid <old> -> pid <new>` (`<child> restarted: pid <new>` when the child had no process) | 0 |
| `restart <child>`, no supervisor running | `recall: supervise restart: no recall supervisor is running` | 1 |
| `restart <child>`, embedder or chunker recorded `off` by the running supervisor | stderr: `<child> is off: semantic search is off in model_config.yaml`; no state change | 1 |
| `restart <child>`, the child's executable could not be started | `recall: supervise restart: <child> could not be launched; see the supervisor log` | 1 |
| `restart <sidecar>`, the launch is held back (e.g. `port_conflict`) | `recall: supervise restart: <sidecar> was not launched: <reason>; the supervisor retries it under the restart backoff` | 1 |
| `restart <other>` | `recall: supervise restart: "<other>" is not a supervised child; restartable: serve, embedder, chunker` (`cli_validation`) | 1 |
| `restart` with no child, or an unknown action | Parse error and usage (`cli_parse`) | 1 |
| Any action with `--state-dir`, whatever its value (an empty one included) | `recall: supervise: --state-dir does not apply; the supervised state directory is serve.state_dir in supervisor.yaml` | 1 |
| Any action with `--principal` or `--principal-env` | The operator-command refusal of [Caller declaration](surfaces.md#caller-declaration) (`cli_validation`) | 1 |

The `cli_validation` and `cli_parse` rejections are recorded to
`invocation_log` like every other CLI rejection; the other refusals record
nothing.

## `recall secrets check-exposure` (CLI-only, operator only)

```
recall secrets check-exposure [--state-dir <path>]
```

Counts where the values of recall's secrets file appear, without printing any
value. It reads the secrets file itself (`RECALL_SECRETS_FILE`, else the
default location; see the
[Secrets file and admin](../operator/secrets.md)) with the
same load checks as every other reader, and searches for every non-empty value
in it, whatever its key:

| Location | What is searched |
|----------|------------------|
| `supervisor log`, `serve log`, `embedder log`, `chunker log` | Each writer's `<name>.log` and rotated `<name>.log.<n>` files, in `log_dir` from `supervisor.yaml`, in the running supervisor's log directory and in `logs` inside the state directory |
| `respawn loop log` | `loop.log` in the supervisor's control directory |
| `query_log`, `query_results`, `topic_query_log`, `invocation_log` | Every cell of the state directory's log tables, opened read-only without migration; `topic_query_log.topic_params_json` includes submitted Topic keys and aliases |
| `CLI status, undeclared`, `CLI status, as admin` | `recall status` output, table and JSON, produced in-process |
| `MCP status, undeclared`, `MCP status, as admin` | `recall_status` called on `127.0.0.1:<serve.mcp_port>`, the second time with the admin secret in the `X-Recall-Principal` header, sent only to that host and port; a redirect is never followed |
| `respawn loop arguments`, `respawn loop environment`, `supervisor arguments`, `supervisor environment` | The running respawn loop's and supervisor's command line and environment |
| `serve arguments`, `serve environment`, `embedder arguments`, `embedder environment`, `chunker arguments`, `chunker environment` | Each supervised child's command line and environment |

Each value is matched as written and in its JSON string forms without the
surrounding quotes, with and without HTML escaping; identical forms are
searched once. This catches a secret pasted as a Topic key or alias, even one
combining quotes or backslashes with `<`, `>` or `&`. The state directory is
`--state-dir` when given, else `serve.state_dir` from `supervisor.yaml`, else
the default. Processes are found only through the supervisor's own records,
never by name.

**Output.** Exactly one line per location, in the order above, on stdout, and
nothing else:

```
<location>: <count>
<location>: not searched (<reason>)
```

A location that cannot be found or read is `not searched` with a fixed reason,
never `0`; a missing table reports `not searched (the table is not in the
database)` without stopping the other searches. The "as admin" locations are
searched only when the admin secret is `present`. A run writes no file, no
database row and no `invocation_log` row; SQLite may create the database's
empty `-wal` and `-shm` files when serve is not running.

| Outcome | Exit |
|---------|------|
| Every location searched, every count `0` | 0 |
| Any count above `0`, or any location `not searched` | 1 (the report says why; nothing more on stderr) |
| Secrets file missing, failing a load check, or holding no non-empty value | 1, with one stderr line ending `; nothing searched`, such as `recall: secrets file "<path>" does not exist; nothing searched`; no report |
| State directory cannot be resolved | 1, with one stderr line ending `; nothing searched`; no report |
| `--principal` or `--principal-env` given | 1, `cli_validation` (see [Caller declaration](surfaces.md#caller-declaration)) |

What to do with a non-zero count is in the
[Secrets-exposure check](../operator/secrets.md#secrets-exposure-check).
`recall secrets` with no subcommand prints the group's help.

**Rationale for CLI-only surface:** the command reads the operator's secrets
file and, for its admin status check, uses the admin secret, so it must never
be callable by a model. It is the one documented exception to the secrets
file's reader list
([engineering best practices — Secrets](../architecture/engineering-best-practices.md#secrets)).

## `recall install visibility-config` (CLI-only, install step)

```
recall --state-dir <path> install visibility-config
```

The step `make install` runs, with the binary it has just installed, to write
the empty `visibility.yaml` before any connector exists. It is not an operator
command: the `recall install` group and its one subcommand are hidden from
`--help`. What it decides and prints is in the
[Empty `visibility.yaml`](../operator/install.md#empty-visibilityyaml).

**Rationale for CLI-only surface:** it is an install step, not an agent
capability. Its decision needs recall's config loaders and the latch schema,
which the Makefile cannot read, so install hands it to recall.

- **State directory taken as given.** `--state-dir` is required;
  `RECALL_STATE_DIR` and the default never apply.
- **Never creates the database**, on any path. Its `cli_validation` and
  `cli_parse` rejections are classified like every other CLI rejection but
  none is recorded in `invocation_log`, because that write would create the
  database (see the
  [evidence contract](../operator/query-log.md#the-invocation-log--evidence-contract)),
  and no rejection creates the state directory.

| Invocation | Outcome | Exit |
|------------|---------|------|
| `recall install` | Prints the group's help | 0 |
| `visibility.yaml` present | stdout: `install: kept the existing <state>/visibility.yaml (never overwritten)`; nothing is touched | 0 |
| Absent, not a connector deployment | stdout: `install: created <state>/visibility.yaml (empty: visibility defaults)` | 0 |
| Absent, a connector deployment or cannot be established | stderr: the fixed warning in [Empty `visibility.yaml`](../operator/install.md#empty-visibilityyaml); nothing is written | 0 |
| An I/O failure (for example, the state directory is a regular file or cannot be created) | `recall: install visibility-config: <error>`; nothing is written | 1 |
| No `--state-dir` | `recall: install visibility-config: --state-dir is required` (`cli_validation`) | 1 |
| An empty or whitespace-only `--state-dir` | The empty-value refusal of the [global flags](surfaces.md#cli-recall) (`cli_validation`) | 1 |
| An unknown flag | `recall: unknown flag: <flag>` (`cli_parse`) | 1 |
| An extra argument, or an unknown step under `recall install` | `recall: unknown command "<arg>" for "<command>"` and usage (`cli_parse`) | 1 |
| `--principal` or `--principal-env` given | The operator-command refusal of [Caller declaration](surfaces.md#caller-declaration) (`cli_validation`) | 1 |
