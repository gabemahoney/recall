# Operator Setup Guide

This guide walks a net-new operator through provisioning `recall` from scratch.
After completing every step you will have a running `recall serve` that ingests
Slack, serves the CLI and MCP surfaces, and passes release validation.

All concrete values — ports, env vars, file names, error strings — are taken
directly from the shipped implementation.

---

## Install

Prerequisites: Go, git and make. From a checkout whose HEAD is `main`'s
commit, run:

```
make install
```

Install builds `recall` from that commit with Go's embedded VCS stamp and
installs it as `~/.local/bin/recall`. The install directory must be on `PATH`.
To install somewhere else, set `RECALL_INSTALL_BIN_DIR` to a directory you
can write to. It must be an absolute path outside the checkout:

```
make install RECALL_INSTALL_BIN_DIR="$HOME/bin"
```

Pass an already-expanded path, as above, where the shell expands `$HOME`.
Install takes the value literally: make syntax such as
`RECALL_INSTALL_BIN_DIR='$(HOME)/bin'` is not expanded, and is refused
because of the `$`.

The command ends by printing the read-back command for the installed binary
and the restart step (see [Reinstall](#reinstall)).

### Supervisor assets

Alongside the binary, install puts in place everything the
[supervisor](#supervisor) needs:

| File | Installed as |
|------|--------------|
| `recall-supervise-loop`, the respawn loop | `~/.local/bin/recall-supervise-loop` (beside `recall`) |
| `recall-supervise-start`, the start command | `~/.local/bin/recall-supervise-start` (beside `recall`) |
| `recall-supervise.desktop`, recall's autostart entry | `~/.config/autostart/recall-supervise.desktop` |
| `supervisor.yaml`, from the template `deploy/supervisor.yaml` | `~/.config/recall/supervisor.yaml`, only when absent |

- The two scripts and the autostart entry are each written in full to a
  temporary file beside the destination and renamed over it, like the
  binary. A respawn loop that is running keeps running the script it started
  with, so installing while the supervisor runs is safe.
- The autostart entry's `Exec` line names the installed start command by its
  absolute path.
- `supervisor.yaml` is created from the template only when nothing is at
  the config path. An existing file, edited or not, is never overwritten:
  install prints `install: kept the existing <path> (never overwritten)`.
- With `XDG_CONFIG_HOME` set, the autostart entry goes to
  `$XDG_CONFIG_HOME/autostart` and the config to
  `$XDG_CONFIG_HOME/recall/supervisor.yaml`. To put the autostart entry
  elsewhere, set `RECALL_INSTALL_AUTOSTART_DIR` to an absolute path outside
  the checkout.

### Read back the installed commit

```
go version -m ~/.local/bin/recall
```

Among the `build` lines, `vcs.revision` is the commit the binary was built
from; on a clean install it equals `git rev-parse main`. `vcs.modified` is
`false` for a clean build and `true` when untracked files were present.

### Checkout state

Install checks the checkout before it writes anything:

| Checkout state | Install |
|---|---|
| HEAD is not `main`'s commit, or local `main` does not exist | Refuses and changes nothing |
| Tracked files have staged or unstaged changes | Refuses, lists the paths and changes nothing |
| The install directory is inside the checkout | Refuses and changes nothing |
| Only untracked files differ | Proceeds, warns, and the build records `vcs.modified=true` |
| Clean | Records the commit, `vcs.modified=false` |

HEAD may sit on `main`'s commit under any branch name or detached. Gitignored
files do not count: they neither refuse, warn nor mark the build modified. The
untracked-files warning reads:

```
install: warning: untracked files present; the build will be marked modified (vcs.modified=true):
```

followed by one path per line.

An install directory inside the checkout is refused with:

```
install: refused: install directory is inside the checkout: <dir>
```

The supervisor assets' locations are checked the same way, before anything
is written. Each of these refuses and changes nothing:

| Problem | Refusal |
|---|---|
| The autostart directory is relative | `install: refused: autostart directory is not an absolute path: <dir>` |
| The autostart directory is inside the checkout | `install: refused: autostart directory is inside the checkout: <dir>` |
| The config path is relative (check `XDG_CONFIG_HOME` and `HOME`) | `install: refused: supervisor config path is not an absolute path: <path> (check XDG_CONFIG_HOME and HOME)` |
| The config path is inside the checkout | `install: refused: supervisor config is inside the checkout: <path>` |
| The install directory holds a newline, `"`, a backtick, `$`, `\` or `%` | ``install: refused: install directory cannot be quoted in the autostart entry's Exec line (it holds a newline, ", `, $, \ or %): <path>`` |
| A supervisor asset is missing from the checkout | `install: refused: deploy asset missing from the checkout: deploy/<name>` |

### Reinstall

Update `main`, check it out, and run `make install` again. The new binary is
written in full to a temporary file in the install directory and renamed over
`recall`, so a running process never sees a partially written binary. Install
starts, stops and restarts nothing: a running supervisor, respawn loop and
`recall serve` keep the binary and scripts they started with.

To run the new version under the supervisor, stop it, then start it again
with the start command:

```
recall supervise stop
~/.local/bin/recall-supervise-start
```

Install ends with the same step for the directory it installed to:

```
install: restarted nothing; to run the new version: <dir>/recall supervise stop && <dir>/recall-supervise-start
```

Install leaves no binary in the repo root and creates no temporary
directories.

---

## Supervisor

The recall supervisor keeps three children running: `recall serve` and its
two sidecars, the embedder (embedding model) and the chunker (chunking
model). A respawn loop keeps the supervisor running. The supervisor reads its
launch parameters from its own config file at every start. It is CLI-only;
the command reference is [`recall supervise`](../reference/surfaces.md#recall-supervise-cli-only).

Requirements: bash 5.1 or newer as the first `bash` on
`/usr/local/bin:/usr/bin:/bin`, and `flock` and `setsid` from util-linux.
Check the bash version with:

```
env -i PATH=/usr/local/bin:/usr/bin:/bin bash --version
```

### Config file

Location:

- `$XDG_CONFIG_HOME/recall/supervisor.yaml`
- `~/.config/recall/supervisor.yaml` when `XDG_CONFIG_HOME` is unset or empty

The file lives in the config directory, outside the state directory (§1) and
outside every checkout. It holds launch parameters only and never a secret.
Live, host-specific paths belong only in your own `supervisor.yaml`, never in
the repo, the template or the docs.
Edits apply at the next supervisor start; a running supervisor does not reload
the file.

The repo ships a commented template, `deploy/supervisor.yaml`. `make install`
creates the config file from it when none exists and never overwrites an
existing one (see [Supervisor assets](#supervisor-assets)), so edit the
installed copy rather than writing the file by hand. The template leaves the
required `embedder` and `chunker` keys empty, so the supervisor refuses it
(`empty value`) until you fill them in.

#### Keys

The five keys marked required must be present with a value; every other key
is optional, and an absent optional key takes its default. Durations are Go
duration strings such as `90s`, `10m` or `1h30m`.

| Key | Format | Default |
|-----|--------|---------|
| `serve.state_dir` | Absolute path | recall's state-directory rules without a flag (§1): `RECALL_STATE_DIR`, otherwise the XDG data default |
| `serve.mcp_port` | Integer, 1-65535 | `7318` |
| `embedder.binary` | Absolute path of the embedding sidecar's executable | Required |
| `embedder.model` | Absolute path of the recall-owned hub cache root holding the embedding model | Required |
| `embedder.model_id` | Hub model ID, such as `example-org/example-embedding-model`; never a local path (may not start with `/`, `.` or `~`); surrounding whitespace is trimmed | Required |
| `embedder.port` | Integer, 1-65535 | `8080` |
| `embedder.device` | One GPU or MIG device UUID as `nvidia-smi -L` prints it: `GPU-<uuid>` or `MIG-<uuid>`. Checked against `nvidia-smi -L` at every embedder launch: an unlisted device holds the embedder back (`not_started`, see [Health check](#health-check)) and is never replaced by another | None: at every embedder launch, the first MIG device `nvidia-smi -L` lists, else its first GPU |
| `embedder.runtime_lib_dir` | Absolute path of a CUDA runtime library directory; its own entries must include no `libcuda.so*` | None |
| `embedder.args` | List of extra arguments, one non-empty item each | None |
| `chunker.binary` | Absolute path of the chunking sidecar's executable | Required |
| `chunker.model` | Absolute path of the chunking model; for a split model, its first part | Required |
| `chunker.port` | Integer, 1-65535 | `8081` |
| `chunker.args` | List of extra arguments, one non-empty item each | None |
| `readiness_bound` | Positive duration | `5m` |
| `heartbeat_interval` | Positive duration | `10s` |
| `heartbeat_staleness` | Positive duration, greater than `heartbeat_interval` | 3 × the effective `heartbeat_interval` (`30s` with the default interval) |
| `log_dir` | Absolute path | `logs` inside the effective state directory |

The `serve.`, `embedder.` and `chunker.` keys sit under `serve:`,
`embedder:` and `chunker:` mappings; the other keys are top-level.
`serve.mcp_port` is the loopback port of the supervised `recall serve`'s MCP
surface (see `--mcp-port`, §9). `serve.mcp_port`, `embedder.port` and
`chunker.port`, defaults included, must all differ.

A filled-in `embedder` and `chunker` section looks like this:

```yaml
embedder:
  binary: /opt/recall/sidecars/embedder/bin/text-embeddings-router
  model: /opt/recall/models/hub
  model_id: example-org/example-embedding-model
  # device: GPU-<uuid>
  # runtime_lib_dir: /opt/recall/sidecars/embedder/lib
  # args: ["--max-batch-tokens", "16384"]

chunker:
  binary: /opt/recall/sidecars/chunker/bin/llama-server
  model: /opt/recall/models/chunker/model-00001-of-00002.gguf
```

#### Refusal

When the file is missing or invalid the supervisor starts no child, writes
exactly one line, and exits non-zero:

```
supervisor config "<path>" refused: <problem>
```

`<path>` is the config file's path, quoted. `<problem>` is one fixed label from
the table below. The line never carries a configured value, a parser message,
or any other text copied from the file. When a file has several problems, the line reports the one
that comes first in this table, wherever the problems sit in the file:

| `<problem>` | Meaning |
|-------------|---------|
| `file missing` | No file at the config path |
| `file unreadable` | The file exists but cannot be read |
| `not parsable as YAML` | The content is not YAML, repeats a key, or holds more than one document |
| `unknown key` | A key the schema above does not list |
| `value of the wrong type` | `serve`, `embedder`, `chunker` or the whole file is not a mapping; an `args` key is not a list or holds a list or mapping item; or another value is a list or mapping instead of a single value |
| `empty value` | A key with no value (`key:`, `null`, `~`, or blank text), or an empty `args` item |
| `required key missing` | One of `embedder.binary`, `embedder.model`, `embedder.model_id`, `chunker.binary` or `chunker.model` is absent |
| `path not absolute` | A path key (`serve.state_dir`, `log_dir`, `embedder.binary`, `embedder.model`, `embedder.runtime_lib_dir`, `chunker.binary` or `chunker.model`) is a relative path |
| `port outside 1-65535` | `serve.mcp_port`, `embedder.port` or `chunker.port` is not an integer from 1 to 65535 |
| `malformed duration` | A duration key does not hold a Go duration string |
| `duration not positive` | A duration key is zero or negative |
| `embedder.model_id is a local path, not a hub model ID` | `embedder.model_id` starts with `/`, `.` or `~` |
| `embedder.device not a GPU or MIG UUID` | `embedder.device` is not exactly one `GPU-<uuid>` or `MIG-<uuid>` |
| `heartbeat_staleness not greater than heartbeat_interval` | The effective `heartbeat_staleness` does not exceed the effective `heartbeat_interval` |
| `serve.mcp_port, embedder.port and chunker.port not distinct` | Two of the three effective ports are equal |
| `embedder.runtime_lib_dir directly holds a libcuda.so* entry` | An entry directly in `embedder.runtime_lib_dir` has a name starting `libcuda.so`; subdirectories are not looked at, and a directory that cannot be listed passes this check |

A file that passes every check above can still be refused when it omits
`serve.state_dir` and no default state directory resolves (see §1). The
supervisor then starts no child, writes this one line, and exits non-zero:

```
supervisor config "<path>": no default state directory resolvable; set serve.state_dir to an absolute path
```

Fix the named problem and start the supervisor again.

### Start, stop and restart

Start the supervisor with the start command, installed beside `recall`:

```
~/.local/bin/recall-supervise-start
```

It returns at once, printing
`recall-supervise-start: started the recall respawn loop in a new session (log: <path>)`.
It clears the stop marker left by a `recall supervise stop`, then starts the
respawn loop detached from your terminal, in a new session, with a minimal
environment (see [Start command environment](#start-command-environment)).
The loop runs `recall supervise run`, and the supervisor launches the
embedder, the chunker and `recall serve` (see
[Children and start order](#children-and-start-order)). When a loop is already
running, the start command prints that it `keeps running and nothing new was
started`, and exits 0.

Stop the loop, the supervisor and everything it started:

```
recall supervise stop
```

Stop waits until the supervisor and every child are down (serve is stopped
first, then the chunker, then the embedder; the same order applies to
children left running by a supervisor that died), then prints what it stopped and
`stop marker set; nothing is relaunched until the next start`. The
loop sees the stop marker and exits. Nothing is relaunched until you run the
start command again or the autostart entry runs it at your next login. Stop
works when no supervisor is running and when `supervisor.yaml` is missing or
invalid.

Restart one child under a running supervisor:

```
recall supervise restart serve
recall supervise restart embedder
recall supervise restart chunker
```

The supervisor stops the named child and launches it again at once; the
other children keep running. The command prints
`<child> restarted: pid <old> -> pid <new>`. With no supervisor running it
exits 1 with `recall: supervise restart: no recall supervisor is running`.
When a sidecar cannot be launched (see [Port conflicts](#port-conflicts)), the
command exits 1 with
`recall: supervise restart: <child> was not launched: <reason>; the supervisor retries it under the restart backoff`.

The global `--state-dir` flag does not apply to any `recall supervise`
command; passing it is refused (see [State directory](#supervised-state-directory)).

### Health check

After a start, check the supervisor and serve through the supervised state
directory (`serve.state_dir`, or the default state directory, §1):

```
~/.local/bin/recall-supervise-start
recall status --state-dir <serve.state_dir>
```

A healthy start shows a heartbeat no older than `heartbeat_staleness` and
every child `running`:

```
supervisor: running, last heartbeat <time>
CHILD     STATE    RESTARTS_LAST_HOUR  LAST_EXIT  DETAIL
chunker   running  0                   -          -
embedder  running  0                   -          device MIG-<uuid> (GPU 0, MIG device 0)
serve     running  0                   -          -
```

A child shows `waiting` until it answers its health check (see
[Children and start order](#children-and-start-order)). A launched
embedder's `DETAIL` names the device it was launched on (here the first MIG
device of GPU 0; a whole GPU shows as `device GPU-<uuid> (GPU <i>)`), and
`--json` carries the same in the embedder's `device` object (`uuid`, `gpu_index`, and
`mig_device_index` for a MIG device; see the
[surface reference](../reference/surfaces.md#supervisor-block)). How to
read other states:

| Status shows | Meaning |
|---|---|
| `supervisor: running` | The supervisor is alive and beating |
| `supervisor: not_running, ... stopped at <time>` | Stopped on purpose (`recall supervise stop`, or a signal to the supervisor) |
| `supervisor: not_running, last heartbeat <time>` with no stop time | The heartbeat is stale: the supervisor died. The respawn loop relaunches it within 2 minutes. If it stays stale longer, read `loop.log` (see [Logs](#logs)) for why, and run the start command in case no loop is running |
| serve `not_started`, `DETAIL` `waiting for the sidecars to become ready` | serve is held until both sidecars are ready or `readiness_bound` expires |
| serve `DETAIL` `started degraded, not ready: <sidecar>[, <sidecar>]` | serve's current process was launched while the named sidecars were not ready. It serves what it can and recovers on its own once they are back |
| A child `backoff`, `DETAIL` `backoff <delay>, next attempt at <time>` | The child exited and waits to be relaunched (see [Relaunch and adoption](#relaunch-and-adoption)) |
| A sidecar `port_conflict`, `DETAIL` `port <n> is held by a process this supervisor did not start; backoff ...` | Another program holds the sidecar's port (see [Port conflicts](#port-conflicts)) |
| A child `not_started`, `DETAIL` `launch failed` | Its executable could not be started; `supervisor.log` has the error |
| embedder `not_started`, `DETAIL` `embedder.device is not listed by nvidia-smi -L; backoff ...` | `nvidia-smi -L` lists devices, but not the one `embedder.device` names. The embedder is not run on another device; fix or remove the key, or restore the device |
| embedder `not_started`, `DETAIL` `nvidia-smi -L lists no GPU or MIG device; backoff ...` | The driver lists no GPU or MIG device, whether or not `embedder.device` is set (conditions: [device selection](../architecture/supervisor.md#16-sidecar-children)) |
| embedder `not_started`, `DETAIL` `nvidia-smi -L could not be run; backoff ...` | `nvidia-smi` could not be found, failed or did not finish (conditions: [device selection](../architecture/supervisor.md#16-sidecar-children)). `supervisor.log` has the cause; for a non-zero exit it quotes `nvidia-smi`'s first output line |
| embedder `not_started`, `DETAIL` `nvidia-smi -L output is not in the recognised format; backoff ...` | The listing has a GPU or MIG line recall does not parse, such as the legacy `MIG-GPU-<uuid>/<gi>/<ci>` form (conditions: [device selection](../architecture/supervisor.md#16-sidecar-children)). `supervisor.log` names the line number and quotes the line |
| embedder `DETAIL` `device <uuid> (GPU <i>[, MIG device <j>])` | The device the embedder's current process was launched on, as `nvidia-smi -L` lists it: its UUID, its GPU index and, for a MIG device, its MIG device index. The operator's GPU proof matches the embedder's process against this device |
| A child `stopped` | The child was stopped on purpose; it stays down until the next start |

### Respawn loop

The respawn loop keeps `recall supervise run` running:

- It takes a single-instance lock first. A second loop for the same control
  directory exits at once and starts nothing, so the start command and the
  autostart entry are safe to run when a loop is already running.
- Whenever the supervisor exits, whatever the reason, the loop relaunches it
  unless the stop marker is set. The delay starts at 2 s and doubles after
  each run shorter than 5 minutes, capped at 2 minutes; a run of 5 minutes or
  more starts again from 2 s. A killed supervisor is back within 2 minutes,
  and a supervisor that keeps refusing a broken `supervisor.yaml` is retried
  at a slowing pace, never in a tight loop. The relaunched supervisor adopts
  the children that are still running.
- `recall supervise stop` ends it, also while it waits out a delay.

The loop's log is `loop.log` in the control directory (see [Logs](#logs)).
Each relaunch decision is one line:

```
supervisor (pid <n>) <how it ended> after <duration>; backoff <delay>, next launch at <time>
```

`<how it ended>` is `exited with status <s>` or
`was killed by signal <n> (SIG<name>)`.

Start the loop only with the start command, never by running
`recall-supervise-loop` yourself: the start command clears the stop marker and
detaches the loop with the minimal environment.

### Autostart at login

`make install` puts recall's own autostart entry,
`recall-supervise.desktop`, in `~/.config/autostart/` (or
`$XDG_CONFIG_HOME/autostart`). A desktop session that follows the XDG
autostart convention runs it at login. It runs the start command, so it
clears any stop marker and starts the loop: a `recall supervise stop` lasts
until your next login. To keep recall from starting at login, delete
`recall-supervise.desktop` from that directory; the next `make install` puts
it back.

### Start command environment

The loop, and through it the supervisor, never inherits the environment of
the shell or session that ran the start command. Its environment holds only:

| Variable | Value |
|----------|-------|
| `PATH` | Fixed: `/usr/local/bin:/usr/bin:/bin` |
| `LANG` | Fixed: `C.UTF-8` |
| `HOME` | From the caller; required, and must be an absolute path |
| `XDG_STATE_HOME`, `XDG_CONFIG_HOME`, `XDG_DATA_HOME` | From the caller, when set and non-empty |
| `RECALL_STATE_DIR` | From the caller, when set and non-empty |
| `TMPDIR`, `RECALL_QUERY_LOG`, `RECALL_INVOCATION_LOG_CAP` | From the caller, when set and non-empty |

- The XDG variables locate the control directory, `supervisor.yaml` and the
  default state directory. Run `recall supervise stop` and `recall status`
  with the same values as the start, or they look at different files.
- `RECALL_STATE_DIR` gives the default state directory when
  `supervisor.yaml` has no `serve.state_dir`.
- The last row is what the supervisor passes on to serve (see
  [Child environments](#child-environments)). serve's TEI and LLM endpoints
  are not among them: the supervisor sets them from `embedder.port` and
  `chunker.port`.

A login start runs with the desktop session's environment, not your shell's.
A variable you export only in a shell startup file applies when you run the
start command from that shell, not when the autostart entry runs it at login.
Set what a login start needs in the session environment, or prefer
`serve.state_dir` in `supervisor.yaml` over `RECALL_STATE_DIR`.

### Run in the foreground

`recall supervise run` runs the supervisor in your terminal, without the
respawn loop:

```
recall supervise run
```

It launches the sidecars and `recall serve` and keeps them running until
`recall supervise stop`, `SIGTERM` or `SIGINT` (Ctrl-C). On any of those it
stops every child, serve first, records the stop and exits 0. Nothing
relaunches it when it exits.

Only one supervisor runs per control directory, so a foreground `run` while
the respawn loop's supervisor is running starts nothing and exits 1:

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

If a loop still holds the lock, `flock -n` exits 1 and removes nothing; wait a
few seconds, or run `recall supervise stop` again, and retry.

No loop relaunches a foreground `run`. The next start command or login
autostart starts the respawn loop as usual; while the foreground supervisor is
still running, the loop's supervisor finds the instance lock held and exits,
and the loop retries it after its backoff delay.

### Control directory and stop marker

The supervisor keeps its single-instance lock, its control record and the
stop marker in a control directory that does not depend on `supervisor.yaml`.
The respawn loop keeps its own lock (`loop.lock`) and log (`loop.log`) there
too:

```
${XDG_STATE_HOME:-$HOME/.local/state}/recall/supervisor
```

`recall supervise stop` creates the file `stop` there before it stops
anything. While that marker exists, `recall supervise run` starts nothing and
exits 1:

```
recall: supervise run: recall supervisor explicitly stopped by `recall supervise stop`; nothing started until the start command clears the stop marker <path>
```

Neither `run` nor the respawn loop removes the marker; it stays set until the
start command clears it, whether you run it or the autostart entry does at
login, or you clear it to [run in the foreground](#run-in-the-foreground).
A script can test for it with:

```
[ -e "${XDG_STATE_HOME:-$HOME/.local/state}/recall/supervisor/stop" ]
```

### Supervised state directory

The supervised serve's state directory is `serve.state_dir`. When the key is
absent, the supervisor applies §1 without a flag: `RECALL_STATE_DIR` from the
supervisor's own environment, otherwise the XDG data default. The supervisor
launches serve as:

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
`supervisor/state.json` inside that state directory. To see them, run:

```
recall status --state-dir <serve.state_dir>
```

Its output ends with a supervisor block: whether the supervisor is running,
and each child's state, restarts in the last hour and last exit. It works
while serve is down. The fields are in the
[surface reference](../reference/surfaces.md#supervisor-block).

### Children and start order

The supervisor starts its children in this order:

1. **The embedder**, `embedder.binary`, run directly as
   `--model-id <embedder.model_id> --huggingface-hub-cache <embedder.model>
   --hostname 127.0.0.1 --port <embedder.port>` followed by `embedder.args`.
   It is ready once `GET /info` on its port answers 2xx.
2. **The chunker**, `chunker.binary`, run directly as
   `--model <chunker.model> --host 127.0.0.1 --port <chunker.port>` followed
   by `chunker.args`. It is ready once `GET /health` on its port answers 2xx
   (it answers 503 while the model loads).
3. **serve**, launched as soon as both sidecars are ready. If
   `readiness_bound` (default `5m`, measured from the supervisor's start)
   expires first, serve is launched anyway and starts degraded: status shows
   `started degraded, not ready: <sidecar>[, <sidecar>]` on serve's row.
   Until then serve shows `not_started` with
   `waiting for the sidecars to become ready`.

A child counts as ready only when the answer comes from a listening socket
the child itself owns. serve is pointed at the sidecars through its
environment, on the configured `embedder.port` and `chunker.port` (see
[Child environments](#child-environments)).

The supervisor runs only `recall` itself and the two configured binaries; it
never runs an external sidecar start script. Starting a sidecar needs no
network: the embedder loads its model from the hub cache at `embedder.model`
and every model-hub lookup it attempts fails locally, and the chunker loads
the local file `chunker.model`. Put the complete model in the hub cache
before the first start.

Each child has its own relaunch policy:

- A sidecar that exits is relaunched on its own. serve is never stopped or
  relaunched because of a sidecar; it reports the sidecar as down on its
  status surfaces and recovers once the sidecar is ready again.
- Once serve has been launched, the readiness wait never applies again. A
  later serve relaunch happens at once; if a sidecar is not ready at that
  moment, serve's row shows `started degraded` naming it.
- `recall supervise restart serve` while serve is held ends the wait and
  launches serve at once.

### Port conflicts

Before every sidecar launch the supervisor checks the sidecar's port. Any
process listening there at that moment is one the supervisor did not start,
including a sidecar you started by hand; only a sidecar the supervisor
started itself and finds still running when it starts is taken over (see
[Relaunch and adoption](#relaunch-and-adoption)). When a process is listening
on the port:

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
sidecar at once instead of waiting for the next check.

serve's own port is handled differently: serve cannot bind a port another
process holds, exits, and is relaunched under backoff (see below). The other
process is never signalled.

### Relaunch and adoption

- **Relaunch timing.** When a child exits without being asked to, the
  supervisor relaunches it after a backoff: 2 s after the first quick exit,
  doubling with each further consecutive quick exit (2 s, 4 s, 8 s, 16 s,
  32 s, 64 s), capped at 2 minutes. A child that ran for at least 5 minutes
  before exiting starts again from 2 s. Each decision is one line in
  `supervisor.log`:

  ```
  <child> exited (<exit description>); backoff <delay>, next attempt at <time>
  ```

- **Readiness.** serve counts as ready once it answers HTTP on
  `127.0.0.1:<serve.mcp_port>` from a listening socket it owns; the sidecars
  once their health endpoint answers 2xx from a socket they own.
- **Adoption.** Children do not die with the supervisor. When the supervisor
  stops unexpectedly, the next `recall supervise run` recognises the children
  it started and supervises them again instead of launching second copies.
- **Never kills an unknown process.** The supervisor and `recall supervise
  stop` signal only processes the supervisor started, checked by PID and
  process start time. A recorded PID that now names another process is never
  signalled.
- **Stop grace.** Stopping a child sends `SIGTERM`, then `SIGKILL` if it has
  not exited 35 s later; serve's own drain (§9) finishes inside that grace.

### Child environments

No child inherits the supervisor's environment. Each child's environment is
built from nothing and holds exactly the variables listed for it, and nothing
else. A passed-through variable is copied by its exact name, and only when it
is set and non-empty in the supervisor's environment. A derived variable is
set by the supervisor from `supervisor.yaml` or the launch. The supervisor
reads and passes no secret.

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
| `PATH` | Fixed: `/usr/local/bin:/usr/bin:/bin` |
| `LANG` | Fixed: `C.UTF-8` |

Only the embedder gets a library search path, and only
`embedder.runtime_lib_dir`. No child's library search path ever includes a
CUDA `compat` directory: nothing else can add one, and a `runtime_lib_dir`
that directly holds a `libcuda.so*` entry is refused (see [Refusal](#refusal)).

No Slack token variable reaches supervised serve, so the legacy Slack tail
(§6) does not run under the supervisor. Foreground `recall serve` (§9)
remains the way to run it.

### Logs

Logs go to `log_dir` (default: `logs` inside the state directory):

- `supervisor.log` — the supervisor's own decisions: launches, readiness,
  exits, backoff, adoption and stops;
- `serve.log` — serve's stdout and stderr;
- `embedder.log` and `chunker.log` — each sidecar's stdout and stderr.

The respawn loop's log is `loop.log` in the control directory
(`${XDG_STATE_HOME:-$HOME/.local/state}/recall/supervisor/loop.log`): the
loop's starts, relaunch decisions and exits, plus anything the supervisor
writes to its stdout and stderr, such as a `supervisor.yaml` refusal line.

Each log rotates at 4 MB into `<name>.log.1` (newest) to `<name>.log.3`
(oldest), so a log keeps at most four files. All recall-supervised logs
together stay within a 100 MB total budget.

The supervisor enforces the child log caps, so they hold only while a
supervisor runs. A child left running after its supervisor crashed writes to
its log uncapped until the next `recall supervise run` adopts it.

---

## 1. State directory

`recall` keeps all persistent state in a single directory on the host.
Resolution order (first non-empty wins):

1. `--state-dir <path>` flag passed to every `recall` subcommand
2. `RECALL_STATE_DIR` environment variable
3. Default: `$XDG_DATA_HOME/recall` when `XDG_DATA_HOME` is set, otherwise
   `$HOME/.local/share/recall`

The directory is created automatically if it does not exist. All subsequent
paths in this guide are written relative to the chosen state directory.

### Backup rule (SR-1.1)

Stop `recall serve` before copying the state directory. A raw file copy of a
running WAL database is not a supported backup path. The database file is
`recall.db` inside the state directory; both that file and the WAL files
(`recall.db-wal`, `recall.db-shm`) must be captured in the same copy
operation while the process is stopped.

---

## 2. `model_config.yaml`

`recall serve` reads `model_config.yaml` from the root of the state directory
on every startup. The file must exist and be valid before the store is opened.
No upgrade state is written until after the file is accepted.

### Schema

```yaml
embedding_model: Qwen3-Embedding-0.6B
```

The only required field is `embedding_model`. The value is compared
byte-for-byte against the model identity reported by the TEI sidecar.

### Four startup-refusal cases

`recall serve` prints one of the following to stderr and exits non-zero when
the config is invalid. In no case does the process enter upgrade mode or write
to the database.

| Case | Trigger | Error text (verbatim) |
|------|---------|----------------------|
| (i) Missing file | `model_config.yaml` absent from the state directory | `model_config.yaml is missing: expected at <absolute-path>` |
| (ii) Unparsable | File exists but is not valid YAML, or `embedding_model` is missing or empty | `model_config.yaml at <path> is unparsable: <reason>` |
| (iii) Unservable | TEI backend responds with a different model than configured | `embedding model "<name>" is not servable: backend is serving "<other-name>"` |
| (iii) Unservable | TEI backend responds with an error | `embedding model "<name>" is not servable: backend responded: <error>` |
| (iv) Dimension mismatch | Probed dimension differs from the required 1024 | `embedding model "<name>" produces dimension <N> but the embeddings table requires dimension 1024: a dimension-changing model requires rebuilding the vec0 embeddings table, which is out of scope for v1 — pick a model with dimension 1024 or plan a full rebuild` |

If the TEI backend is simply unreachable at startup (connection refused, 5xx,
timeout), the process accepts the config and comes up with the embedder
reported as down on the availability surface. Faults (iii) and (iv) only fire
when the backend responds definitively.

---

## 3. Supported ingest surfaces

**Slack is the only supported ingest surface in v1.**

`recall serve` ingests content from Slack via two complementary paths:

- **Socket Mode tail** — real-time message stream, active while `recall serve` runs.
- **slackdump cold-start backfill** — one-shot export of channel history run on first
  startup when the store contains no Slack items (see §7).

There is no CLI command, MCP tool, or configuration file to load
arbitrary text into recall. Loading a non-Slack corpus is only possible through
internal Go packages (`internal/ingest/testingester`, `core.NewIngestSink`, and a
worker drain), the same path used by the eval suite under `test/eval/harness/state.go`.
That path is internal and unsupported for production operators — it requires writing
Go code against unexported package APIs that may change without notice.

If neither Slack token is set, `recall serve` starts without an ingest tail (valid,
but no data will be ingested until credentials are provided).

---

## 4. TEI sidecar (embedding model)

This section covers a foreground `recall serve` (§9), for which the operator
starts TEI before `recall serve`. Under the [supervisor](#supervisor), the
supervisor runs it as the embedder.

**Model:** `Qwen3-Embedding-0.6B` (1024-dimensional vectors)  
**Port:** `8080` (default; TEI binds `127.0.0.1:8080`)

Example launch with GPU (L40):

```
text-embeddings-router \
  --model-id Qwen3-Embedding-0.6B \
  --port 8080
```

Example launch on CPU (float32, as observed in CI on 2026-09-18):

```
text-embeddings-router \
  --model-id Qwen3-Embedding-0.6B \
  --port 8080 \
  --dtype float32
```

TEI is stateless with respect to the recall corpus. Killing and restarting it
loses no data; `recall serve` detects availability via the `/info` health probe.

Override the endpoint when TEI is on a non-default port:

```
export RECALL_TEI_ENDPOINT=http://127.0.0.1:9080
```

The TEI endpoint must be a loopback URL (`127.0.0.1`, `::1`, or `localhost`).
Non-loopback endpoints are refused at construction.

### Embedder tier selection

`recall` supports two embedder tiers, selected by `RECALL_EMBEDDER`:

| `RECALL_EMBEDDER` value | Tier | Description |
|-------------------------|------|-------------|
| unset or `tei` | Real TEI (default) | Connects to the loopback TEI sidecar. Production path. |
| `fake` | Deterministic fake | In-process concept-basis fake embedder. Offline / test use only. |
| Any other value | Unknown | Embedder reports down; every semantic/hybrid query is refused. |

**Default:** When `RECALL_EMBEDDER` is unset or empty, the real TEI tier is used.

**Fake tier (`RECALL_EMBEDDER=fake`):**

Requires `RECALL_FAKE_CONCEPT_TABLE` to be set to the path of a concept-table JSON
file. The JSON shape is `{"concept-a": ["kw1", "kw2"], ...}` — a map from concept
name to a list of keywords that the fake uses as a deterministic basis for embedding.

```
export RECALL_EMBEDDER=fake
export RECALL_FAKE_CONCEPT_TABLE=/path/to/concepts.json
```

If `RECALL_EMBEDDER=fake` but `RECALL_FAKE_CONCEPT_TABLE` is unset or the file is
missing or malformed, the behavior differs by path:

- **Ingest / serve path:** the embedder reports down and the embedder health seam is
  disabled — same effect as an unreachable TEI sidecar.
- **CLI query path (`recall query`):** `resolveEmbedder` in `cmd/recall/query.go`
  treats this as a hard construction error and exits non-zero immediately.
  If `RECALL_FAKE_CONCEPT_TABLE` is unset, the error names both env vars:

  ```
  RECALL_EMBEDDER=fake requires RECALL_FAKE_CONCEPT_TABLE to point at a JSON concept-table file
  ```

  If the path is set but the file is missing or malformed, `fake.LoadConceptTable`
  returns the underlying I/O or JSON parse error. In either case the query does not
  run.

The fake tier is the main input to the eval suite (`test/eval`), which uses it to run
offline without a GPU. It is not intended for production deployments.

---

## 5. llama-server sidecar (chunking model)

Under the [supervisor](#supervisor), the supervisor runs llama-server as the
chunker; the launch below is for a foreground `recall serve` (§9).

**Model:** `Qwen2.5-7B-Instruct` quantized GGUF, Q5_K_M class  
**Port:** `8081` (default; `recall` defaults to `http://127.0.0.1:8081`)

The chunker is a background pipeline worker that produces chunk rows (FTS and
vector) from ingested items. Those chunk rows are used by the query path for
direct chunk retrieval (FTS and KNN on chunk text/embeddings) across both
surfaces (CLI, MCP). The sidecar itself is never called during retrieval
— it is called at ingest time to build the chunk rows that retrieval then reads.

If the sidecar is unavailable, the query path stays operational (chunk rows
already in the store continue to be searched); the ingest path reports
`not_operational` with reason `chunking backend unavailable` because new items
cannot be chunked until the sidecar recovers.

**Backfill guarantee.** Chunk rows are guaranteed present for all eligible
historical data because the ChunkWorker processes all `pending_chunk` rows
regardless of when items were originally ingested. Any item ingested before the
chunker started (or while the chunker was lagged) accumulates a `pending_chunk`
row that is processed on the next ChunkWorker drain cycle — no separate backfill
path or operator action is required.

Example launch:

```
llama-server \
  --model Qwen2.5-7B-Instruct-Q5_K_M.gguf \
  --port 8081 \
  --host 127.0.0.1
```

Like TEI, llama-server is stateless. Killing and restarting it loses no data.

Override the endpoint when the server is on a non-default port:

```
export RECALL_LLM_ENDPOINT=http://127.0.0.1:9081
```

---

## Drain run

The drain run measures how fast `recall serve` works through a large backlog
against the live sidecars. A seeded generator writes 50,000 messages over 50
conversations into a test state directory. A test `recall serve` then embeds
and chunks them while the driver times both queues.

- **Embed drain:** the hard target. Every message must be embedded within
  24 hours of the run's start.
- **Chunk drain:** measured only. If it takes longer than 24 hours, file a
  follow-up; the run has not failed.

### When and where

Run it once, right after provisioning the sidecars (§4, §5), and before any
Slack connector is enabled.

The run never touches production:

- **State directory:** a new, test-owned directory. The path must not exist
  yet, its parent must exist, and it must not be, contain or sit inside the
  production state directory (§1). The driver creates it and removes that
  exact path when the run ends. Put the parent on the same filesystem as the
  production state directory: that is the disk the free-space floor
  protects.
- **MCP port:** the test serve gets its own free loopback port. Never use
  `7318` or `serve.mcp_port`; the driver refuses both.
- **Sidecars:** the test serve uses the running embedder and chunker. The
  production serve keeps running and is not touched.

### Pre-flight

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
is 1.21 GB, so the run needs **9.81 GB free**. GB here is 2^30 bytes, the unit
`df -h` reports.

The projection is deliberately conservative. It is calibrated so that no
measured small run (up to 2,400 messages) used more than it projects. The
live run records the real size as `test_db_bytes_at_end` next to the
projection in `pre-flight`.

Check before you start:

```
df -h <parent of the test state directory>
```

Work out the projected use: the used space `df -h` reports plus 1.21 GB for
the test database, as a percentage of the filesystem's size. If that is above
70%, the disk watchdog's alert level, tell the deployment's owner before you
start. The driver only warns about it once it is running: it reports the same
projected use and, above 70%, prints a warning but still runs.

**`pending: disk`.** When free space is below the requirement, the driver
prints the verdict and one `pending: disk` line, creates nothing and exits
`3`:

```
verdict: pending: disk
pending: disk: free <X.XX> GB (<bytes>) on <dir>; required 9.81 GB (<bytes>) = floor 8.00 GB + projected database 0.50 GB + log cap 0.10 GB + test database 1.21 GB
```

Record the run as pending in the ticket, with that line, and tell the
deployment's owner. Run it again once the space is there.

### Run

Build the driver first, from the root of a recall checkout. Put the binary in
a directory outside the checkout: an untracked file inside it marks the next
install dirty.

```
go build -o <dir outside the checkout>/drainrun ./test/perf/cmd/drainrun
```

Run that binary, not `go run`. `go run` exits `1` whenever the program exits
non-zero, so exit codes `3`, `4` and `5` are never seen. It also does not
forward SIGTERM to the driver, so the driver cannot tear down.

The run can take up to 24 hours. Start it inside `tmux`, or in the background
with `nohup … &`, so it outlives your login. Replace the placeholder values
from your `supervisor.yaml`:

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

The driver checks that the embedder reports `-embedding-model-id` and that the
chunker's `/health` is ok, then creates the state directory, generates the
backlog and starts the test serve. The run's clock starts when the test serve
starts.

Progress goes to stderr, one `drainrun:` line at a time. Two early lines name
what the run owns. Note them; they are what you need if the driver is killed:

```
drainrun: generating the backlog into <test state directory>
drainrun: test serve started: pid <serve PID>, MCP port <port>
```

To stop a run early, press Ctrl-C, or run `kill <driver PID>` when it runs in
the background. SIGINT, SIGTERM and SIGHUP all stop it the same way, so
closing the terminal does too: the driver stops the test serve, removes the
state directory, prints the summary and exits `5`.

When the run is over, remove the driver binary by its exact path:

```
rm -- <dir outside the checkout>/drainrun
```

### Exit codes

| Code | Meaning |
|------|---------|
| `0` | Both drains completed |
| `1` | Refused (bad input, production port or directory, port in use, sidecar check) or failed, including a failed teardown |
| `2` | Bad flags |
| `3` | `pending: disk`; nothing was created |
| `4` | The timeout passed before both drains completed |
| `5` | Interrupted (SIGINT, SIGTERM or SIGHUP) |

### Reading and recording the summary

At the end the driver prints a `key: value` summary on stdout. It writes no
results file. Paste the whole summary into the ticket or the rollout notes.
Live results (timings, counts, free space, paths) never go into a tracked
file.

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
  incomplete`: the embed target is met. File a follow-up for the chunk drain.
- `embed_drain: incomplete` at the timeout, or any failed embed rows: the
  embed target is missed.
- Record the failed chunk and summary rows from `chunk_drain` too, even when
  the chunk drain completed.

### Recovery after a killed driver

A driver killed with SIGKILL cannot tear down. Its test serve keeps running
and the state directory stays. The same applies after exit `1` with
`state_dir_removed: false`. Clean up with the PID and path the driver printed
at the start, and nothing else:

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

If no `test serve started` line was printed, no serve was started. Only
step 3 applies. Never stop processes by name or pattern: the production serve
is a `recall serve` too.

---

## 6. Slack app provisioning

`recall` uses its own dedicated Slack app, independent of any other app
installed to the workspace. This is intentional: sharing an app would couple
two projects' credential surfaces and expand recall's install footprint to
scopes it does not need.

**What is never ingested:** Direct messages and group DMs (MPDMs) are out of
scope. The app manifest deliberately omits `im:history`, `mpim:history`, and
the corresponding event subscriptions, so DM content is unreachable by
construction.

### Step 1 — Create the app from the manifest

The canonical app definition is at `slack-app-manifest.yml` in the repo root.
It declares:

- Bot scopes: `channels:history`, `groups:history`, `channels:read`,
  `groups:read`, `users:read`
- Event subscriptions: `message.channels`, `message.groups`
- Socket Mode enabled

Go to [api.slack.com/apps](https://api.slack.com/apps), click **Create New
App**, choose **From an app manifest**, paste the contents of
`slack-app-manifest.yml`, and create the app.

### Step 2 — Add the app-level token

The manifest schema cannot express the `connections:write` app-level token
scope. After the app is created:

1. In the app settings page, go to **Settings → Basic Information**.
2. Under **App-Level Tokens**, click **Generate Token and Scopes**.
3. Add the `connections:write` scope.
4. Generate the token. It begins with `xapp-`.

### Step 3 — Install the app to the workspace

In **Settings → Install App**, install the app to your workspace. After
installation you will have a bot token beginning with `xoxb-`.

### Step 4 — Set environment variables

```
export RECALL_SLACK_APP_TOKEN=xapp-...   # app-level token (connections:write)
export RECALL_SLACK_BOT_TOKEN=xoxb-...  # bot token (API calls)
```

Both are required for the Socket Mode tail. If either is set without the
other, `recall serve` exits non-zero naming the missing credential.

If neither is set, `recall serve` runs without the Slack tail (valid for
non-Slack deployments).

Note: `RECALL_SLACK_BOT_TOKEN` (Socket Mode tail) is distinct from
`RECALL_SLACK_TOKEN` (slackdump-driven cold-start backfill). Set both when
using both paths.

---

## 7. slackdump auth (cold-start backfill)

`recall serve` runs a cold-start backfill via `slackdump` on first startup
when the store has no Slack items. This subprocess is AGPL-contained — its
code is never linked or imported.

**Binary path:** `slackdump` must be on `PATH`, or override with:

```
export RECALL_SLACKDUMP_BIN=/path/to/slackdump
```

**Auth:** slackdump uses the Slack bot token passed as `RECALL_SLACK_TOKEN`
(note: not `RECALL_SLACK_BOT_TOKEN` — the backfill and tail paths use
separate variable names). Set it to the `xoxb-...` bot token:

```
export RECALL_SLACK_TOKEN=xoxb-...
```

slackdump writes its export archive into a staging area inside the state
directory. The path is managed automatically; no operator configuration is
needed for the staging location.

---

## 8. Channel disallow list

By default the recall service ingests every channel the bot token can see.
To exclude channels, create a text file at any path and point `recall serve`
at it:

```
export RECALL_SLACK_DISALLOW=/path/to/disallow.txt
```

File format:

```
# One channel ID per line (e.g. C0123ABCD)
# Blank lines and comment lines are ignored
C0123ABCD
C9EXAMPLE
```

The file is consulted at each ingest boundary (not cached). An edit takes
effect on the next message or backfill pass without a restart.

A missing file is not an error; absence admits every channel.

### Retroactive prune

Adding a channel to the disallow list after it has already been ingested does
not remove existing items. To retroactively remove all items for a channel:

```
recall ingest slack forget <channel-id>
```

This command is CLI-only, destructive, and cannot be undone. It deletes every
item for the channel, runs the full delete cascade (FTS, embeddings,
annotations), and resets the channel's backfill high-water mark so a
subsequent re-add re-ingests from origin.

The rationale for CLI-only: `recall serve` and any agent process it hosts
share the same Unix user. Exposing a destructive operation on the MCP
surface would allow an agent to trigger it accidentally. Restricting it to the
CLI sidesteps that risk without requiring an authentication model.

For architecture details on the ingester, see
[docs/architecture/ingester.md](../architecture/ingester.md).

---

## 9. Starting `recall serve`

`recall serve` runs either under the supervisor, which launches it with the
state directory and port from `supervisor.yaml` (see [Supervisor](#supervisor)),
or in the foreground with the command below. Run it in the foreground when it
needs the Slack tail, whose tokens the supervisor does not pass.

```
recall serve [--state-dir <path>] [--mcp-port <port>] [--log-level <level>]
```

| Flag | Default | Notes |
|------|---------|-------|
| `--state-dir` | See §1 | Overrides `RECALL_STATE_DIR` |
| `--mcp-port` | `7318` | MCP Streamable HTTP surface port (loopback only; bind host is hard-coded to `127.0.0.1`) |
| `--log-level` | `info` | Accepted for interface stability; structured logger wired in a later task |

The MCP surface binds `127.0.0.1:<--mcp-port>`. No flag, config file, or
environment variable can move it off the loopback interface.

On first startup with a fresh state directory:

1. `model_config.yaml` is read and TEI is probed.
2. The database is opened and the active model ID is initialized.
3. A cold-start Slack backfill runs (if `slackdump` is configured and no
   Slack items exist).
4. The Socket Mode tail starts (if credentials are configured).
5. The MCP surface (`127.0.0.1:7318`) becomes ready.

Shutdown is graceful on `SIGINT` or `SIGTERM`: the process stops accepting,
drains in-flight requests, stops background workers, and closes the store. A
second signal or a 30-second drain timeout forces an exit.

**Fault containment.** A panic while serving one MCP tool call fails only that
call — the caller gets the generic
[internal-error tool result](../reference/surfaces.md#internal-errors) — and
the process keeps running. The panic value and stack go to `recall serve`'s
stderr as one entry:

```
recall mcp: recovered panic in tool <tool>: <panic value>
<goroutine stack>
```

A panic in the recorder that writes a rejected call's
[`invocation_log` row](#the-invocation-log--evidence-contract) does not fail
the call: that row is dropped, the request proceeds, and the entry reads:

```
recall mcp: recovered panic in rejection recorder (class <class>, tool "<tool>"): <panic value>
<goroutine stack>
```

A panicking availability probe is contained the same way (see
[Status is always responsive](upgrade-and-availability.md#status-is-always-responsive)).
A panic anywhere else — startup and `model_config.yaml` checks, the ingest and
background workers, the cold-start backfill, the Slack tail and gap repair, the
upgrade engine — deliberately crashes the process with Go's panic trace on
stderr and a non-zero exit.

---

## 10. Release validation

After initial deployment and after every upgrade, run:

```
make release-validate
```

This command:

1. Probes TEI (`http://127.0.0.1:8080/info`) and llama-server
   (`http://127.0.0.1:8081/health`) — fails within ~10 s if either is
   unreachable.
2. Builds the `recall` binary.
3. Runs the release-tagged acceptance suite against the live sidecars.

Override endpoints or the drain budget when sidecars are on non-default
ports or a slower box needs more time:

```
make release-validate \
  RECALL_TEI_ENDPOINT=http://127.0.0.1:9080 \
  RECALL_LLM_ENDPOINT=http://127.0.0.1:9081 \
  RECALL_RELEASE_DRAIN_TIMEOUT=1h
```

`RECALL_RELEASE_DRAIN_TIMEOUT` is a Go duration string (e.g. `"1h"`,
`"45m"`) that overrides the testkit corpus load-and-drain default budget
at process scope. See the Makefile header for authoritative wording.

Observed runtimes:

- GPU-backed (TEI on L40, llama-server GPU-offloaded): ~5–10 minutes
- CPU-backed (TEI v1.9.4 CPU float32, llama.cpp CPU-only): ~1 m 37 s

`make release-validate` exiting 0 is the authoritative gate: every
release-tagged test passed and the deployment is valid to ship.

---

## 11. Query log (`RECALL_QUERY_LOG`)

`recall` records every executed query — and every fresh-query refusal — to the
state-directory database (`recall.db`, §1). The log lets feedback and eval
tooling attribute a result back to the request that produced it, and lets an
operator audit what was searched.

Three tables hold the log — the two query tables below, plus `invocation_log`
for rejected invocations (documented under the evidence contract further down):

- `query_log` — one row per executed query or fresh refusal: `request_id`,
  `timestamp`, `surface` (`cli`, `rest`, `mcp`, or `direct`; `rest` appears only
  on historical rows recorded before the REST surface was removed — idea b.256),
  the query `text`,
  the `intent` (the caller's natural-language question; SQL NULL when absent),
  `mode`, `filters_json`, `k`, `half_life_days`, `refused` / `refusal_reason`,
  `latency_ms`, `result_count`, and `has_more`.
- `query_results` — one row per delivered result envelope, keyed to its
  `query_log` row: `rank` (1-based delivery order), `item_id` (the envelope's
  smallest constituent item ID), and the final delivered `score`.

**Privacy implication.** The raw query and intent text is persisted in the state
directory in cleartext, and `query_results` rows outlive the items they reference
(deleting or forgetting an item does not purge log rows). On a shared box, a
privacy-sensitive corpus, or an ephemeral debugging run, treat the state
directory as containing a durable record of every search.

### The switch

| `RECALL_QUERY_LOG` value | Effect |
|--------------------------|--------|
| unset, empty, or `on` | Capture enabled (**default**). |
| `off` | Capture disabled: zero rows are written. |

The value is trimmed and case-folded, so `ON`, ` off `, and `On` are all
accepted. There is no CLI flag; the environment variable is the only knob.

With `off`, the query still runs and returns a byte-identical response — the
page-level `request_id` is still minted — only the durable log rows are
withheld.

Any other value is a hard configuration error naming the variable and both
accepted values:

```
RECALL_QUERY_LOG="maybe": unknown value (want "on" or "off")
```

`recall serve` fails this at startup and exits non-zero; a one-shot
`recall query` fails it at invocation. In neither case does the query path
proceed with a misconfigured audit knob.

A log-write failure never affects a query response: the served page and error
are returned unchanged, and at most one diagnostic line is written to the
`recall serve` log (or the `recall query` stderr) per failed write.

### Inspecting the log

`sqlite3` against `recall.db` is the supported access path. Stop `recall serve`
first if you need a consistent read of a WAL database (§1). Example — the 10
most recent queries with their delivered result counts:

```
sqlite3 "$RECALL_STATE_DIR/recall.db" \
  "SELECT datetime(timestamp,'unixepoch') AS ts, surface, mode, text, result_count
     FROM query_log
     ORDER BY id DESC
     LIMIT 10;"
```

To see the per-result ranks and scores for one request:

```
sqlite3 "$RECALL_STATE_DIR/recall.db" \
  "SELECT r.rank, r.item_id, r.score
     FROM query_results r
     JOIN query_log q ON q.id = r.query_log_id
    WHERE q.request_id = '<uuid>'
    ORDER BY r.rank;"
```

### The invocation log — evidence contract

`RECALL_QUERY_LOG` gates a further table under the same switch: `invocation_log`
records CLI and MCP invocations that `recall` *rejected* before they ever became
a query — parse failures, validation failures, and MCP dispatch/schema/handler
rejections. A rejected invocation never minted a `request_id` and produced no
results, so this table is separate from `query_log` by construction: it carries
no `request_id` and no foreign keys to `query_log` or the items.

This subsection is the evidence contract for those rows — the stable shape
downstream tooling reads. The CLI/MCP rejection-logging parity guarantees (identical
non-fatality and row shape) are stated in the
[surface reference](../reference/surfaces.md#cli-recall). Each column, with its
per-surface semantics:

| Column | Type | Contract |
|--------|------|----------|
| `id` | integer, autoincrement | Primary key. Also the read and eviction order key: rows are read newest-last by ascending `id`, and the retention cap evicts oldest-first by ascending `id`. |
| `timestamp` | integer | Unix seconds, stamped by the application at rejection time (same convention as `query_log.timestamp`). |
| `surface` | text | Exactly `cli` or `mcp` — never `rest` or `direct`. |
| `rejection_class` | text | One of the closed five-value set below. |
| `tool_name` | text, nullable | SQL NULL on CLI rows. On MCP rows, the verbatim attempted tool name — including a hallucinated name the caller invented for an unregistered tool. |
| `raw_input` | text | CLI: the post-binary argv as a JSON array of strings. MCP: the verbatim raw tool-call arguments JSON. An MCP call with no arguments is stored as the literal `{}` (two bytes, no coercion to `""` or `null`). |
| `error_text` | text | The exact caller-facing rejection text. CLI: the message after the `recall: ` prefix. MCP: the tool-error `TextContent`, or — for a dispatch rejection — the JSON-RPC error message. |

**The closed five-class set.** `rejection_class` is one of exactly these five,
stamped as a constant at the hook site that turned the invocation away; no sixth
value exists and no class is ever derived from error prose:

- `cli_parse` — a CLI parse rejection (flags/positional args) before the
  subcommand body ran.
- `cli_validation` — a CLI validation rejection inside the subcommand body,
  before any core call.
- `mcp_dispatch` — an unknown or hallucinated tool name, rejected at the MCP
  receiving middleware before any handler was selected.
- `mcp_schema` — a known tool whose arguments failed schema validation.
- `mcp_handler` — a handler-level validation rejection, after schema validation
  but before the core call.

**Three pre-dispatch MCP cases produce no row.** A malformed JSON-RPC frame, a
call to an unknown JSON-RPC method (a method name the server does not implement,
e.g. `no/such/method` — the well-known methods `initialize`, `tools/list`, and
`tools/call` are all served normally), and a `tools/call` whose params fail to
unmarshal (the SDK screens the request shape before the receiving middleware, and
the stdio bridge rejects it locally without forwarding) are turned away before the
dispatch hook observes them, so none writes an `invocation_log` row.

**Absence is ambiguous.** A rejection that produced no row can mean any of three
things and the table cannot distinguish them: logging was off (`RECALL_QUERY_LOG`
= `off`), the write was attempted and failed (a non-fatal write failure is
swallowed — see the query-log non-fatality note above), or the rejection was one
of the pre-dispatch MCP cases that never reaches the hook. Do not read a missing
row as proof an invocation was accepted.

**JSON-RPC code and data are not stored.** For an MCP dispatch rejection only the
`error_text` (the JSON-RPC error message) is persisted; the numeric error code
and any structured `data` are not. The wire stability of the code and data is
covered by the MCP wire tests, not by this log.

### The invocation log — operator knobs

The invocation log records CLI and MCP invocations `recall` rejected before they
became a query — an unknown flag on `recall query`, a hallucinated MCP tool name,
arguments that failed schema validation. Because a rejected invocation never
minted a `request_id`, it cannot appear in `query_log`; this table is the only
durable evidence that the rejection happened. The row shape, the five rejection
classes, and the caveats are the evidence contract above.

**Gate.** The invocation log is gated by the same `RECALL_QUERY_LOG` switch that
gates `query_log` — see [The switch](#the-switch). There is no separate knob:
`off` withholds `invocation_log` rows just as it withholds `query_log` rows.

**Privacy implication.** Each row stores the caller's raw input verbatim in
cleartext in the state directory: the post-binary argv for a CLI rejection, and
the raw tool-call arguments for an MCP rejection, alongside the exact rejection
`error_text`. As with the query log, treat the state directory as a durable
cleartext record — on a shared box or a privacy-sensitive deployment, argv and
tool arguments (which may carry query text or filter values) persist here even
though the invocation was turned away.

**Retention cap (`RECALL_INVOCATION_LOG_CAP`).** The table is bounded by a fixed
row cap, evicting oldest-first once a write would exceed it. The default is
`10000` rows; unset or empty keeps the default, and a positive decimal integer
overrides it. There is no CLI flag; the environment variable is the only knob.

A malformed value — non-integer, zero, or negative — is handled differently on
each surface, and the contrast is deliberate:

| Surface | Malformed `RECALL_INVOCATION_LOG_CAP` |
|---------|----------------------------------------|
| `recall serve` | Refuses to start and exits non-zero, even when logging is `off` — a misconfigured retention knob must not fall through to the default. |
| `recall` one-shot CLI rejection path | Skips the invocation-log write silently. The command's output and exit code are byte-identical to a run with the write disabled; the bad cap never disturbs the rejection already being reported. |

**Non-fatality.** A log-write failure never changes a command's outcome. On the
CLI rejection path this is stronger than the query log's at-most-one-diagnostic-line
posture: the write adds **zero** additional bytes to any stream on every path, so
a failed invocation-log write produces no diagnostic line at all and leaves the
command's output byte-identical.

To read the log, `sqlite3` against `recall.db` is the supported access path; stop
`recall serve` first for a consistent read of a WAL database (§1). Example — the
20 most recent rejections, newest-first:

```
sqlite3 "$RECALL_STATE_DIR/recall.db" \
  "SELECT datetime(timestamp,'unixepoch') AS ts, surface, rejection_class, error_text
     FROM invocation_log
     ORDER BY id DESC
     LIMIT 20;"
```
