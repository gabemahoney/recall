# Supervisor operations

The recall supervisor keeps `recall serve` running, plus the embedder
(embedding model) and chunker (chunking model) when semantic search is on.
A respawn loop keeps the supervisor running. The supervisor reads
its [config file](supervisor-config.md) at every start. It is CLI-only; the
command reference is
[`recall supervise`](../reference/operator-commands.md#recall-supervise-cli-only),
and the design is in the [supervisor architecture](../architecture/supervisor.md).

Requirements: bash 5.1 or newer as the first `bash` on
`/usr/local/bin:/usr/bin:/bin`, GNU coreutils (including `timeout`), and
`flock` and `setsid` from util-linux. `systemctl` and `systemd-run` are
optional; cgroup isolation needs both and a reachable systemd user manager.
Check the bash version with:

```
env -i PATH=/usr/local/bin:/usr/bin:/bin bash --version
```

## Start, stop and restart

Start the supervisor with the start command, installed beside `recall`:

```
~/.local/bin/recall-supervise-start
```

It clears the stop marker and starts the respawn loop detached in a new
session with a [minimal environment](#start-command-environment). Once the
loop holds its lock, it prints:

```
recall-supervise-start: started the recall respawn loop in a new session (scope: <unit>; log: <path>)
```

For placement and its limits, see [Respawn loop](#respawn-loop).
When cgroup isolation is unavailable, it prints one warning on stderr and
uses the direct launch, whose success line
is `recall-supervise-start: started the recall respawn loop in a new session (log: <path>)`.
The loop runs `recall supervise run`, which launches the
[children](#children-and-start-order). When a loop is already running, it
prints that it `keeps running and nothing new was started`, and exits 0.
That path makes no manager calls, emits no isolation warning and does not
move the existing loop. A new start waits up to 5 s for the loop's lock;
each manager query or scope launch has its own 5 s timeout plus 1 s kill
grace. A placement error exits 1; inspect it as described under [Logs](#logs).

Stop the loop, the supervisor and everything it started:

```
recall supervise stop
```

Stop waits until the supervisor and every child are down (serve, then the
chunker, then the embedder, including children of a supervisor that died),
then prints what it stopped and
`stop marker set; nothing is relaunched until the next start`. Nothing is
relaunched until the start command runs again, by you or by autostart at
your next login. Stop works with no supervisor running and with
`supervisor.yaml` missing or invalid. Sidecars recorded `off` stay `off`.

Restart one enabled child under a running supervisor:

```
recall supervise restart serve
recall supervise restart embedder
recall supervise restart chunker
```

The supervisor stops the named child and launches it again at once; the
other children keep running. The command prints
`<child> restarted: pid <old> -> pid <new>`. With no supervisor running it
exits 1 with `recall: supervise restart: no recall supervisor is running`.
When a sidecar cannot be launched (see [Port conflicts](#port-conflicts)),
it exits 1 with
`recall: supervise restart: <child> was not launched: <reason>; the supervisor retries it under the restart backoff`.

Restarting an `off` embedder or chunker exits 1, changes nothing and prints
exactly:

```
<child> is off: semantic search is off in model_config.yaml
```

The running supervisor's recorded state controls this refusal. After
editing `semantic_search` in `model_config.yaml`, stop and start the
supervisor to apply it; restarting a child does not reload the switch.

The global `--state-dir` flag does not apply to any `recall supervise`
command; passing it is refused (see
[Supervised state directory](#supervised-state-directory)).

### Bots across serve restarts and reboots

A bot's entry runs [`recall mcp-stdio`](../reference/mcp.md#recall-mcp-stdio),
which waits for serve and never exits because serve is down. A bot started
before serve, or kept running across a serve restart or a supervisor stop
and start, gets recall once serve is up, with no reconnect or bot restart.
Until then its tool calls return `recall serve unavailable, retrying: …`,
succeeding within seconds of serve's row reading `running`. If it persists,
check that `claude mcp get recall` in the bot's directory shows serve's
`--mcp-port`.

## Respawn loop

The respawn loop keeps `recall supervise run` running:

- It takes a single-instance lock first, so a second loop for the same
  control directory exits at once and starts nothing.
- Whenever the supervisor exits, the loop relaunches it unless the stop
  marker is set, after a delay that starts at 2 s and doubles after each run
  shorter than 5 minutes, capped at 2 minutes; a run of 5 minutes or more
  starts again from 2 s. The relaunched supervisor applies the
  [adoption and off cleanup rules](#relaunch-and-adoption).
- `recall supervise stop` ends it, also while it waits out a delay.

The loop's log is `loop.log` in the control directory (see [Logs](#logs)).
Each relaunch decision is one line, where `<how it ended>` is
`exited with status <s>` or `was killed by signal <n> (SIG<name>)`:

```
supervisor (pid <n>) <how it ended> after <duration>; backoff <delay>, next launch at <time>
```

Start the loop only with the start command, never by running
`recall-supervise-loop` yourself: the start command clears the stop marker
and detaches the loop with the minimal environment.

For both manual starts and desktop autostart, a reachable systemd user
manager places the new loop in a fresh scope under `background.slice`
before detachment. The loop, supervisor and children then survive a kill
of the starter's cgroup, including one by systemd-oomd, provided the kill
does not also target recall's scope or a common ancestor. This adds no
outer restart policy: a killed loop is not restarted.

If either optional client is missing or the manager query fails or times
out, stderr contains `warning: cgroup isolation is unavailable`. The start
command uses `setsid` alone: recall survives terminal hangup, but a kill of
the starting cgroup also kills recall. If a reachable manager refuses
placement or its client setup fails, start exits nonzero without attempting
a direct fallback. A timeout can leave startup unconfirmed; inspect the
scope and lock state before retrying.

## Autostart at login

`make install` puts `recall-supervise.desktop` in `~/.config/autostart/`
(or `$XDG_CONFIG_HOME/autostart`), which an XDG desktop session runs at
login. It runs the start command, so a `recall supervise stop` lasts until
your next login. To keep recall from starting at login, delete the file;
the next `make install` puts it back.

This is graphical-login autostart only. Scope placement does not enable
boot or no-login startup, enable lingering, or promise survival across
user-manager shutdown, logout of all user sessions or reboot.

## Start command environment

The loop, and through it the supervisor, never inherits the environment of
the shell or session that ran the start command. Its environment holds only:

| Variable | Value |
|----------|-------|
| `PATH` | Fixed: `/usr/local/bin:/usr/bin:/bin` |
| `LANG` | Fixed: `C.UTF-8` |
| `HOME` | From the caller; required, and must be an absolute path |
| `XDG_STATE_HOME`, `XDG_CONFIG_HOME`, `XDG_DATA_HOME` | From the caller, when set and non-empty |
| `RECALL_STATE_DIR` | From the caller, when set and non-empty |
| `TMPDIR`, `RECALL_QUERY_LOG`, `RECALL_INVOCATION_LOG_CAP`, `RECALL_SECRETS_FILE`, `RECALL_SQLITE_COMPILE_CACHE_DIR` | From the caller, when set and non-empty |

- The XDG variables locate the control directory, `supervisor.yaml` and the
  default state directory. Run `recall supervise stop` and `recall status`
  with the same values as the start, or they look at different files.
- `RECALL_STATE_DIR` gives the default state directory when
  `supervisor.yaml` has no `serve.state_dir`.
- The last row, with `HOME` and `XDG_CONFIG_HOME`, is what the supervisor
  passes on to serve (see
  [Child environments](supervisor-config.md#child-environments)).
  `XDG_CONFIG_HOME` and `RECALL_SECRETS_FILE` locate serve's secrets file;
  they name a path, never a secret (see
  [Secrets file location](secrets.md#secrets-file-location)). serve's
  embedder and chunker endpoints are set from `embedder.port` and
  `chunker.port`.
  The optional [SQLite compilation cache](serve.md#sqlite-compilation-cache)
  path must name a private, trusted directory; sidecars do not receive it.

A login start uses the desktop session's environment, not your shell's: set
what it needs there, and prefer `serve.state_dir` over `RECALL_STATE_DIR`.

Only the start command's systemd clients receive `XDG_RUNTIME_DIR` and
`DBUS_SESSION_BUS_ADDRESS`, when nonempty, alongside `HOME` and fixed `PATH`
and `LANG` in a separate environment built from empty. Neither connection
variable nor any manager-added environment reaches the loop, supervisor or
serve. The start command neither imports nor changes the manager-wide
environment.

## Run in the foreground

`recall supervise run` runs the supervisor in your terminal, without the
respawn loop:

```
recall supervise run
```

On `recall supervise stop`, `SIGTERM` or `SIGINT` (Ctrl-C) it stops every
child, serve first, and exits 0; nothing relaunches it. Only one supervisor
runs per control directory, so a `run` beside the loop's supervisor starts
nothing and exits 1:

```
recall: supervise run: another recall supervisor is already running; nothing started
```

While the stop marker is set, `run` refuses too (see
[Control directory and stop marker](#control-directory-and-stop-marker)). To
run in the foreground after a `recall supervise stop`, clear the marker only
while no respawn loop holds `loop.lock`, then run:

```
d="${XDG_STATE_HOME:-$HOME/.local/state}/recall/supervisor"
flock -n "$d/loop.lock" rm -f "$d/stop" && recall supervise run
```

If a loop still holds the lock, `flock -n` exits 1 and removes nothing; wait
a few seconds, or run `recall supervise stop` again, and retry. A loop
started while the foreground `run` is up retries its own supervisor under
backoff.

## Control directory and stop marker

The supervisor keeps its single-instance lock, its control record and the
stop marker in a control directory that does not depend on
`supervisor.yaml`. The respawn loop keeps its lock (`loop.lock`) and log
(`loop.log`) there too:

```
${XDG_STATE_HOME:-$HOME/.local/state}/recall/supervisor
```

`recall supervise stop` creates the file `stop` there before it stops
anything. While that marker exists, `recall supervise run` starts nothing
and exits 1:

```
recall: supervise run: recall supervisor explicitly stopped by `recall supervise stop`; nothing started until the start command clears the stop marker <path>
```

Only the start command clears it (or you, to
[run in the foreground](#run-in-the-foreground)). A script can test for it:

```
[ -e "${XDG_STATE_HOME:-$HOME/.local/state}/recall/supervisor/stop" ]
```

## Supervised state directory

The supervised serve's state directory is `serve.state_dir`. When the key is
absent, the supervisor applies [§1](setup.md#1-state-directory) without a
flag: `RECALL_STATE_DIR` from its own environment, otherwise the XDG data
default. The supervisor launches serve as:

```
recall serve --state-dir <state dir> --mcp-port <serve.mcp_port>
```

- The global `--state-dir` flag is refused on `recall supervise`, so a flag
  never appears to move the supervised state directory:

  ```
  recall: supervise: --state-dir does not apply; the supervised state directory is serve.state_dir in supervisor.yaml
  ```

- `RECALL_STATE_DIR` never reaches serve's environment; serve receives the
  directory only as its `--state-dir` argument.
- Point `recall status` and other one-shot commands at the same directory,
  for example `recall status --state-dir <serve.state_dir>`.

The supervisor writes its heartbeat and each child's state to
`supervisor/state.json` inside that state directory. `recall status
--state-dir <serve.state_dir>` ends with a supervisor block built from it,
even while serve is down; the fields are in the
[surface reference](../reference/surfaces.md#supervisor-block), and how to
read them in [Health checks](health-checks.md).

Status shows no process IDs. To find a child's PID, read it from the state
file, or take the `pid=` of the process listening on the child's port:

```
python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["children"][sys.argv[2]].get("pid"))' \
  <serve.state_dir>/supervisor/state.json embedder
ss -ltnp 'sport = :<embedder.port>'
```

Use `serve`, `embedder` or `chunker` as the child name, and the matching
`serve.mcp_port`, `embedder.port` or `chunker.port`. A child that is not
running has no `pid` in the state file, so the first command prints `None`.

## Children and start order

With semantic search off at supervisor startup, it starts serve immediately
after [leftover cleanup](#relaunch-and-adoption), without a sidecar
readiness wait. Neither that launch nor a later serve launch is marked
degraded because of the sidecars. The sidecars stay `off`: they are never
launched, adopted, probed, resolved for a device or retried. No `nvidia-smi`
or device listing runs.

With semantic search on, the supervisor starts its children in this order:

1. **The embedder**, `embedder.binary`, run directly as
   `--model-id <embedder.model_id> --huggingface-hub-cache <embedder.model>
   --hostname 127.0.0.1 --port <embedder.port>` followed by `embedder.args`.
   It is ready once `GET /info` on its port answers 2xx.
2. **The chunker**, `chunker.binary`, run directly as
   `--model <chunker.model> --host 127.0.0.1 --port <chunker.port>` followed
   by `chunker.args`, then `--n-gpu-layers 0` in `cpu` mode or
   `--n-gpu-layers 999` in the `dedicated` and `shared` modes. In those two
   modes the device is picked from `nvidia-smi -L` before every launch (see
   [§5](setup.md#5-chunking-sidecar-chunker)). It is ready once
   `GET /health` on its port answers 2xx (it answers 503 while the model
   loads).
3. **serve**, launched as soon as both sidecars are ready. If
   `readiness_bound` (default `5m`, from the supervisor's start) expires
   first, serve is launched anyway and starts degraded: its row shows
   `started degraded, not ready: <sidecar>[, <sidecar>]`. Until then serve
   shows `not_started` with `waiting for the sidecars to become ready`.

A child counts as ready only when the answer comes from a socket it owns;
serve, once it answers HTTP on `127.0.0.1:<serve.mcp_port>`. The supervisor
runs only `recall` and the two configured binaries, and starting a sidecar
needs no network: both load the models [Provisioning](provisioning.md) put
in place.

- A sidecar that exits is relaunched on its own. serve is never stopped or
  relaunched because of a sidecar; it reports it down and recovers.
- Once serve has been launched, the readiness wait never applies again. A
  later serve relaunch happens at once; if a sidecar is not ready then,
  serve's row shows `started degraded` naming it.
- `recall supervise restart serve` while serve is held ends the wait and
  launches serve at once.

## Port conflicts

Before every sidecar launch the supervisor checks the sidecar's port. A
listener it did not start (a sidecar you started by hand included; its own
are [adopted](#relaunch-and-adoption)) means:

- the sidecar shows `port_conflict` with
  `port <n> is held by a process this supervisor did not start`;
- the supervisor never signals or kills that process and never starts a
  second sidecar on the port;
- serve is not held for it: once `readiness_bound` expires serve starts
  degraded, naming the sidecar;
- the supervisor checks again under the restart backoff and launches the
  sidecar as soon as the port is free. Each check is one line in
  `supervisor.log`:

  ```
  <child> not launched (<reason>); backoff <delay>, next attempt at <time>
  ```

To clear a conflict, stop the other program yourself, or set a free
`embedder.port` or `chunker.port` in `supervisor.yaml` and restart the
supervisor (`recall supervise stop`, then the start command). To find the
holder:

```
ss -ltnp 'sport = :<port>'
```

After stopping the holder, `recall supervise restart <sidecar>` launches the
sidecar at once instead of waiting for the next check. serve's own port is
handled differently: serve cannot bind a port another process holds, exits,
and is relaunched under backoff. The other process is never signalled.

## Relaunch and adoption

The rules are in the
[supervisor architecture](../architecture/supervisor.md#6-restart-policy-and-child-states);
what an operator sees:

- **Relaunch timing.** A child that exits unasked is relaunched after a
  backoff: 2 s after the first quick exit, doubling with each further
  consecutive quick exit, capped at 2 minutes. A child that ran for at least
  5 minutes, or that you restart with `recall supervise restart <child>`,
  starts again from 2 s; the count survives supervisor stops and starts
  while that child remains enabled.
  Each decision is one line in `supervisor.log`:

  ```
  <child> exited (<exit description>); backoff <delay>, next attempt at <time>
  ```

- **Adoption.** Children do not die with the supervisor. The next
  `recall supervise run` recognises the children it started and supervises
  them again instead of launching second copies, except sidecars disabled
  by its startup switch. Before recording those sidecars `off`, it stops
  any identity-matched leftovers with the process-group stop policy below.
  Unknown or reused PIDs are never signalled. If cleanup fails, startup
  fails and preserves the prior durable state for a later stop or start.
- **Never kills an unknown process.** The supervisor and
  `recall supervise stop` signal only processes the supervisor started,
  checked by PID and process start time.
- **Stop grace.** Stopping a child sends `SIGTERM`, then `SIGKILL` if it has
  not exited 35 s later; serve's own drain ([serve](serve.md)) finishes
  inside that grace.

## Logs

Logs go to `log_dir` (default: `logs` inside the state directory):

- `supervisor.log`: the supervisor's own decisions: launches, readiness,
  exits, backoff, adoption and stops;
- `serve.log`: serve's stdout and stderr, including the
  [chunk and summary worker lines](sidecars.md#chunk-and-summary-worker-log-lines);
- `embedder.log` and `chunker.log`: each sidecar's stdout and stderr.

The respawn loop's log is `loop.log` in the control directory
(`${XDG_STATE_HOME:-$HOME/.local/state}/recall/supervisor/loop.log`): the
loop's starts, relaunch decisions and exits, plus anything the supervisor
writes to its stdout and stderr, such as a `supervisor.yaml` refusal line.

Start-command warnings and errors go to its stderr. A `cgroup placement
failed` error names the scope, the failing client operation or exit status,
whether `loop.lock` is held or startup is unconfirmed, and the loop log.
Inspect `systemctl --user status <unit>` and that log before another start;
a client timeout does not prove that no loop started. To diagnose the
degraded warning, check both clients are on the caller's `PATH` and run
`systemctl --user show --property=Version --value` in the same session.

Each log rotates at 4 MB into `<name>.log.1` (newest) to `<name>.log.3`
(oldest), so a log keeps at most four files. All recall-supervised logs
together stay within a 100 MB budget. The child log caps hold only while a
supervisor runs: a child left running after its supervisor crashed writes
uncapped until the next `recall supervise run` adopts it or stops it as an
off sidecar.
