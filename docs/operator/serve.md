# Starting `recall serve`

`recall serve` runs under the supervisor, which passes the state directory
and port from `supervisor.yaml` (see
[Supervisor operations](supervisor-operations.md)), or in the foreground:

```
recall serve [--state-dir <path>] [--mcp-port <port>] [--log-level <level>]
```

| Flag | Default | Notes |
|------|---------|-------|
| `--state-dir` | See [State directory](setup.md#1-state-directory) | Overrides `RECALL_STATE_DIR` |
| `--mcp-port` | `7318` | MCP Streamable HTTP surface port (loopback only; bind host is hard-coded to `127.0.0.1`) |
| `--log-level` | `info` | Accepted for interface stability; structured logger wired in a later task |

No flag, config file or environment variable can move the MCP surface off
`127.0.0.1`.

## Startup order

1. `connectors.yaml` is validated, before anything is written. An invalid
   file, or a missing one while the database holds instance data, stops
   serve here (see
   [Invalid or missing file](connectors.md#invalid-or-missing-file)).
2. `topics.yaml` is read, before the embedder is contacted and before
   anything is written. An invalid file stops serve here (see
   [Invalid `topics.yaml`](topics-config.md#invalid-topicsyaml)); with both
   this and step 1 failing, serve prints step 1's line.
3. [`model_config.yaml`](setup.md#2-model_configyaml) is read once and its
   semantic-search switch held until restart. With the switch on, serve
   probes the embedder. With it off, serve checks for an unfinished upgrade and
   [refuses it](upgrade-and-availability.md#turning-semantic-search-off-during-an-unfinished-upgrade)
   before a writable database open.
4. The database is opened. When `connectors.yaml` declares an instance, the
   state directory is marked a
   [connector deployment](connectors.md#a-connector-deployment-is-permanent),
   and the [secrets file](secrets.md) is read. A `rejected` or `insecure`
   admin secret writes one `recall serve:` line to stderr and serve runs on
   with admin disabled.
5. With semantic search on (including when the key is absent), model routing
   initializes a fresh state's active model or compares the existing active
   model with the configured one. A changed model starts or resumes an
   upgrade; an unfinished upgrade whose config names the active model again
   is cancelled (see the
   [upgrade runbook](upgrade-and-availability.md#rolling-back-a-model-upgrade)).
   The [off path](../architecture/semantic-search.md#semantic-search-switch)
   skips model routing while its allowed background work still starts.
6. One cycle loop starts for each enabled connector instance, and logs
   `recall serve: connector instance "<name>" (<kind>) started: cycle interval <interval>`.
7. The MCP surface (`127.0.0.1:7318`) becomes ready.

Serve reads `connectors.yaml`, `topics.yaml` and the admin secret only here;
see [The restart rule](connectors.md#the-restart-rule),
[Changing a cap](topics-config.md#changing-a-cap) and
[When a change takes effect](secrets.md#when-a-change-takes-effect). A Slack
connector instance reads its token from the secrets file afresh each time it
authenticates.

`RECALL_CONNECTOR_BASE_URL` is a [test seam](#test-seams): leave it unset.
Any value other than a loopback `http` URL with an IP host, such as
`http://127.0.0.1:<port>/api/`, stops serve before step 1 with:

```
RECALL_CONNECTOR_BASE_URL must be unset or a loopback http URL such as http://127.0.0.1:<port>/api/ (it is a test seam, never set in production); unset it and start again
```

## Shutdown and fault containment

Shutdown is graceful on `SIGINT` or `SIGTERM`: the process stops accepting,
drains in-flight requests, stops background workers, and closes the store. A
second signal or a 30-second drain timeout forces an exit; after a second
signal, serve still gives any running upgrade the rest of the same 30-second
grace to stop before it closes the store.

A panic while serving one MCP tool call fails only that call (the caller
gets the generic
[internal-error tool result](../reference/mcp.md#internal-errors)) and the
process keeps running. The panic value and stack go to `recall serve`'s
stderr as one entry:

```
recall mcp: recovered panic in tool <tool>: <panic value>
<goroutine stack>
```

A panic in the recorder that writes a rejected call's
[`invocation_log` row](query-log.md#the-invocation-log--evidence-contract)
drops that row and the request proceeds; the entry reads:

```
recall mcp: recovered panic in rejection recorder (class <class>, tool "<tool>"): <panic value>
<goroutine stack>
```

A panicking availability probe is contained the same way (see
[Status is always responsive](availability.md#status-is-always-responsive)).
A panic in one connector instance is contained to it: serve attempts to
record `internal` health and retries with bounded exponential backoff while
other instances keep running, logging one stack per instance and then
counted summaries at most once a minute (see the
retry and health rules in [ingester-serve.md, Isolation and restart](../architecture/ingester-serve.md#isolation-and-restart)).
A panic anywhere else (startup and `model_config.yaml` checks, the ingest and
background workers, the upgrade engine) crashes the process with Go's panic
trace on stderr and a non-zero exit.

## Test seams

`RECALL_CONNECTOR_BASE_URL`, the `RECALL_FAKE_*` variables (with
`RECALL_EMBEDDER=fake`, see
[Embedder tier selection](sidecars.md#embedder-tier-selection)),
`RECALL_EMBED_GATE_LOG` and the `RECALL_TOPIC_*` variables exist for tests
only: operators leave them unset, unset changes nothing, and the supervisor
never passes them to serve. Each one's rules are in the code that reads it:
the `internal/embed/fake` and `internal/embedgate` package comments,
`internal/store/topic_txrecord.go`, `internal/store/topic_lease.go`,
`internal/core/topics_staged.go`, `internal/worker/topic_cleanup.go` and
`internal/topicwritecontrol/control.go`; tests use the helpers in `testkit/`.
These rules are not stated there:

- `RECALL_FAKE_FAIL_AFTER_PROBE` fails calls whether or not a probe ran: no
  earlier probe is required, whatever the fake's package comment says.
- A non-positive `RECALL_FAKE_PROBE_DIM` and an empty
  `RECALL_TOPIC_WRITE_CONTROL_DIR` count as unset.
- A read-only store open ignores `RECALL_TOPIC_LEASE_TTL_MS`.
- The `RECALL_FAKE_CALL_LOG_FILE` log contains input text, so use it only
  with test-owned placeholder data.

Topic timing seams accept positive base-10 whole milliseconds no greater
than the production default. Empty, malformed, non-positive, overflowing
or larger values keep that default; these seams cannot lengthen a timer.

| Variable | Production default | Captured at |
|----------|--------------------|-------------|
| `RECALL_TOPIC_BATCH_SPACING_MS` | 150 ms | Writable store open |
| `RECALL_TOPIC_RETRY_INITIAL_MS` | 60 s | Writable store open |
| `RECALL_TOPIC_REEMBED_CHECK_MS` | 10 s | Topic embed worker construction |

Read-only store opens ignore the two store overrides. The retry override
affects newly scheduled due times; persisted due times, doubling and the
30-minute cap are unchanged. Tests opt in through the
[Topic test helpers](../guides/test-writing-topics.md#waits-holds-and-clocks).

### Slack client creation wait

`RECALL_SLACK_START_WAIT_MS` shortens only the Slack client's creation wait
for tests. Operators leave it unset; it is not production rate tuning.
Serve reads whole base-10 milliseconds once when constructing the connector
scheduler and retains that setting through connector rebuilds. Values from
`1` through `59999` shorten the wait; `60000` keeps the production minute.
Unset or empty, malformed, zero, negative, overflowing and above-default
values retain the `60000` ms default. Inputs are never logged.

The seam cannot change method caps, `Retry-After` holds, the process-wide
`auth.test` window or [ownership handoff waits](../architecture/ingester-slack.md#reader-authentication).
There is no CLI flag or MCP parameter, and the supervisor does not forward it.
The [Slack harness documentation](../../testkit/doc.go) describes test defaults,
explicit overrides and restarts.

### SQLite compilation cache

`RECALL_SQLITE_COMPILE_CACHE_DIR` opts into a disk cache of compiled SQLite
WASM. Unset or empty keeps the driver's uncached defaults. When set, recall
eagerly precompiles SQLite at process startup, even for `--help`; a warm
cache avoids recompilation but still costs cache loading. This is a runtime
cache, separate from Go's build cache. SQLite's memory limits stay unchanged.

The directory must be private and trusted: it holds native machine code.
Neither it nor its contents may be writable or replaceable by untrusted
users. recall does not validate ownership or permissions. Any cache or
precompilation error (including setup, loading, deserialization or writing)
discards the cache before driver initialization. recall then uses uncached
compilation and prints this fixed warning:
`recall: SQLite compilation cache unavailable; using uncached compilation`.
The supervisor passes this optional path to serve, and the start command
carries it through the respawn loop; neither sidecar receives it.

## Release validation

Lexical-Only deployments use the
[CLI/MCP health checks](lexical-only.md#start-and-check-health) instead of
this sidecar-dependent validation.

Before running validation, complete the
[PID-namespace check](../release.md#2-validate-that-exact-commit).
With semantic search on, after initial deployment and after every upgrade,
run:

```
make release-validate
```

It probes the embedder (`http://127.0.0.1:8080/info`) and the chunker
(`http://127.0.0.1:8081/health`) and fails within about 10 s if either is
unreachable, builds the `recall` binary, then runs the release-tagged
acceptance suite against the live sidecars the supervisor runs. Override
the endpoints or the drain budget when `embedder.port` or `chunker.port` is
not the default, or a slower box needs more time:

```
make release-validate \
  RECALL_TEI_ENDPOINT=http://127.0.0.1:<embedder.port> \
  RECALL_LLM_ENDPOINT=http://127.0.0.1:<chunker.port> \
  RECALL_RELEASE_DRAIN_TIMEOUT=1h
```

Each value is taken literally, from the make command line or the
environment, so make syntax such as `$(...)` is not expanded.
`RECALL_RELEASE_DRAIN_TIMEOUT` is a Go duration (`"1h"`, `"45m"`) that
overrides the corpus load-and-drain budget; the Makefile header is
authoritative.

Exit code 0 is the gate: every release-tagged test passed. For exact-commit
validation, timeouts, scratch-filesystem guidance and the stopped-state
backup before installing a release, follow the
[release procedure](../release.md#2-validate-that-exact-commit).
