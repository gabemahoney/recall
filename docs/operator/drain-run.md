# Drain run

The drain run measures how fast `recall serve` works through a large backlog
against the live sidecars. A seeded generator writes 50,000 messages over 50
conversations into a test state directory. A test `recall serve` then embeds
and chunks them while the driver times both queues.

- **Embed drain:** the hard target. Every message must be embedded within
  24 hours of the run's start.
- **Chunk drain:** measured only. If it takes longer than 24 hours, file a
  follow-up; the run has not failed.

## When and where

Run it once, right after [provisioning](provisioning.md), and before any
Slack connector is enabled.

The run never touches production:

- **State directory:** a new, test-owned directory. The path must not exist
  yet, its parent must exist, and it must not be, contain or sit inside the
  production [state directory](setup.md#1-state-directory). The driver
  creates it and removes that exact path when the run ends. Put the parent on
  the same filesystem as the production state directory: that is the disk
  the free-space floor protects.
- **MCP port:** the test serve gets its own free loopback port. Never use
  `7318` or `serve.mcp_port`; the driver refuses both.
- **Sidecars:** the test serve uses the running embedder and chunker. The
  production serve keeps running and is not touched.

## Pre-flight

Before it creates anything, the driver reads the free space on the
filesystem that holds the state directory's parent. It needs:

| Term | Size |
|------|------|
| Free-space floor ([Requirement B](../architecture/engineering-best-practices.md#requirement-b--pre-flight-disk-check-before-a-long-suite)) | 8 GB |
| Projected production database | 0.5 GB |
| Log cap | 0.1 GB |
| Test database | See the formula below |

The test database (database file plus write-ahead log) grows in vec0 blocks:
each conversation reserves a 4 MiB block per 1,024 rows, for item and chunk
embeddings each. The driver projects it as:

```
test database = 48 MiB
                + 8 KiB x messages
                + 2 x 4 MiB x 2 x sum over conversations of ceil(n / 1,024)
```

`n` is a conversation's message count, and the first `2` is the write-ahead
log factor. Messages are split evenly over the conversations.

At the full size of 50,000 messages over 50 conversations the test database
is 1.21 GB, so the run needs **9.81 GB free**. GB here is 2^30 bytes, the
unit `df -h` reports.

The projection is deliberately conservative. It is calibrated so that no
measured small run (up to 2,400 messages) used more than it projects. The
live run records the real size as `test_db_bytes_at_end` next to the
projection in `pre-flight`.

Check before you start:

```
df -h <parent of the test state directory>
```

Work out the projected use: the used space `df -h` reports plus 1.21 GB for
the test database, as a percentage of the filesystem's size. If that is
above 70%, the disk watchdog's alert level, tell the deployment's owner
before you start. The driver only warns about it once it is running: it
reports the same projected use and, above 70%, prints a warning but still
runs.

**`pending: disk`.** When free space is below the requirement, the driver
prints the verdict and one `pending: disk` line, creates nothing and exits
`3`:

```
verdict: pending: disk
pending: disk: free <X.XX> GB (<bytes>) on <dir>; required 9.81 GB (<bytes>) = floor 8.00 GB + projected database 0.50 GB + log cap 0.10 GB + test database 1.21 GB
```

Record the run as pending in the rollout notes, with that line, and tell the
deployment's owner. Run it again once the space is there.

## Run

Build the driver first, from the root of a recall checkout. Put the binary
in a directory outside the checkout: an untracked file inside it marks the
next install dirty.

```
go build -o <dir outside the checkout>/drainrun ./test/perf/cmd/drainrun
```

Run that binary, not `go run`. `go run` exits `1` whenever the program exits
non-zero, so exit codes `3`, `4` and `5` are never seen. It also does not
forward SIGTERM to the driver, so the driver cannot tear down.

The run can take up to 24 hours. Start it inside `tmux`, or in the
background with `nohup … &`, so it outlives your login. Replace the
placeholder values from your `supervisor.yaml`:

```
<dir outside the checkout>/drainrun \
  -recall-bin <path to the installed recall binary> \
  -state-dir <new test state directory> \
  -mcp-port <free port, not 7318 or serve.mcp_port> \
  -tei-endpoint http://127.0.0.1:<embedder.port> \
  -llm-endpoint http://127.0.0.1:<chunker.port> \
  -embedding-model-id <embedder.model_id>
```

| Flag | Default | Meaning |
|------|---------|---------|
| `-recall-bin` | Required | The `recall` binary the test serve runs |
| `-state-dir` | Required | Test state directory to create; removed afterwards |
| `-mcp-port` | Required | The test serve's MCP port |
| `-tei-endpoint` | Required | Embedding sidecar, loopback URL on `embedder.port` |
| `-llm-endpoint` | Required | Chunking sidecar, loopback URL on `chunker.port` |
| `-embedding-model-id` | Required | `embedder.model_id`; the embedder's `/info` must report this ID |
| `-seed` | `1` | Backlog seed. The same seed gives the same backlog |
| `-messages` | `50000` | Backlog message count |
| `-conversations` | `50` | Backlog conversation count |
| `-timeout` | `24h` | Drain timeout, from the run's start |
| `-poll-interval` | `5s` | Queue poll period, which is the timing resolution |
| `-progress-every` | `10m` | Progress line period; negative turns progress off |

The driver checks that the embedder reports `-embedding-model-id` and that
the chunker's `/health` is ok, then creates the state directory, generates
the backlog and starts the test serve. The run's clock starts when the test
serve starts.

Progress goes to stderr, one `drainrun:` line at a time. Two early lines name
what the run owns. Note them; they are what you need if the driver is
killed:

```
drainrun: generating the backlog into <test state directory>
drainrun: test serve started: pid <serve PID>, MCP port <port>
```

To stop a run early, press Ctrl-C, or run `kill <driver PID>` when it runs
in the background. SIGINT, SIGTERM and SIGHUP all stop it the same way, so
closing the terminal does too: the driver stops the test serve, removes the
state directory, prints the summary and exits `5`.

When the run is over, remove the driver binary by its exact path:

```
rm -- <dir outside the checkout>/drainrun
```

## Exit codes

| Code | Meaning |
|------|---------|
| `0` | Both drains completed |
| `1` | Refused (bad input, production port or directory, port in use, sidecar check) or failed, including a failed teardown |
| `2` | Bad flags |
| `3` | `pending: disk`; nothing was created |
| `4` | The timeout passed before both drains completed |
| `5` | Interrupted (SIGINT, SIGTERM or SIGHUP) |

## Reading and recording the summary

At the end the driver prints a `key: value` summary on stdout. It writes no
results file. Paste the whole summary into the rollout notes. Live results
(timings, counts, free space, paths) never go into a tracked file.

| Key | What it records |
|-----|-----------------|
| `verdict` | `completed`, `pending: disk`, `timeout`, `interrupted` or `failed` |
| `pre-flight`, `watchdog` | The free-space arithmetic and the projected use against 70% |
| `state_dir`, `mcp_port`, `serve_pid` | What the run owned |
| `seed`, `messages`, `conversations`, `digest` | The backlog; the same seed and sizes give the same digest |
| `pending_at_start`, `generation_time` | Queue rows at the start and how long generation took |
| `run_start` | The run's start, UTC |
| `embed_drain` | `complete after <duration>` or `incomplete`, with embed rows done, failed and remaining |
| `chunk_drain` | The same for chunk rows, then summary rows |
| `items`, `chunks` | Final counts, with item embeddings, summaries and chunk embeddings |
| `test_db_bytes_at_end` | The test database's real size, to compare with the projected test database in `pre-flight` |
| `free_before`, `free_at_end`, `free_after` | Free space at the pre-flight, when the drains ended and after teardown |
| `state_dir_removed` | `true` once the state directory is gone |

How to read it against the targets:

- The embed target is met only when both hold: `embed_drain: complete after
  <duration>` is under 24 hours, and the same line shows `failed 0`, so the
  item embeddings in `items` equal the messages. The driver counts failed
  rows as finished, so a complete drain can still have failed rows.
- Exit `4` with `embed_drain` complete (`failed 0`) and `chunk_drain:
  incomplete`: the embed target is met. File a follow-up for the chunk
  drain.
- `embed_drain: incomplete` at the timeout, or any failed embed rows: the
  embed target is missed.
- Record the failed chunk and summary rows from `chunk_drain` too, even when
  the chunk drain completed. The reasons, and any messages left unchunked,
  are in the [worker lines](sidecars.md#chunk-and-summary-worker-log-lines)
  of the test serve's log, `<test state directory>/.drainrun/serve.log`. The
  driver removes it at teardown, so copy the `recall chunk worker:` and
  `recall summary worker:` lines out while the run is going.

## Recovery after a killed driver

A driver killed with SIGKILL cannot tear down. Its test serve keeps running
and the state directory stays. The same applies after exit `1` with
`state_dir_removed: false`. Clean up with the PID and path the driver
printed at the start, and nothing else:

1. Confirm the PID is the test serve. The command line must be
   `<recall binary> --state-dir <test state directory> serve --mcp-port <port>`:

   ```
   ps -o pid,args -p <serve PID>
   ```

2. Stop that exact PID, then confirm it is gone. The serve drains for up to
   30 seconds:

   ```
   kill <serve PID>
   ps -p <serve PID>
   ```

3. Remove that exact directory. The test serve's log is
   `.drainrun/serve.log` inside it, if you need it first:

   ```
   rm -rf -- <test state directory>
   ```

If no `test serve started` line was printed, no serve was started. Only step
3 applies. Never stop processes by name or pattern: the production serve is
a `recall serve` too.
