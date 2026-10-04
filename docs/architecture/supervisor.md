# Supervisor architecture

Scope: the design, invariants and rationale of recall's supervisor
(`recall supervise`, package `internal/supervise`), the respawn loop and start
command that keep it running, and the install assets that put them in place
(`deploy/`, `make install`). Operator usage — the
commands, the config keys, relaunch timing, serve's environment and the log
files — is in the
[operator setup guide's Supervisor section](../operator/setup.md#supervisor);
the command synopsis and exit behaviour are in
[the surface reference](../reference/surfaces.md#recall-supervise-cli-only).
Neither is repeated here.

---

## 1. Role and boundaries

- The supervisor is a CLI-only operator process. It manages the processes
  that serve MCP, so it is not itself an MCP tool, and it is not an agent
  capability. This is a documented parity exception (see the surface
  reference).
- `recall supervise run` launches its children from `supervisor.yaml` and
  keeps them running. serve is the only child today. The design is per-child
  throughout: the supervised set is one list, the durable state is keyed by
  child name, restart requests name a child, and the log budget already
  counts future writers.
- serve is launched as recall's own executable with explicit arguments only:
  `serve --state-dir <serve.state_dir> --mcp-port <serve.mcp_port>`.
- `cmd/recall` binds and renders the CLI; every behaviour lives in
  `internal/supervise` and the path helpers in `internal/config`.
  `internal/supervise` imports only `internal/config` and the standard library,
  so status readers can import it without a cycle.

## 2. Config invariants

- One path helper resolves `supervisor.yaml`; nothing else spells the path.
- The file is loaded and validated in full before any child starts. A missing
  or invalid file starts nothing, creates no state directory, and produces one
  line naming the file and a fixed problem label. The line never echoes a
  configured value or parser text.
- The file holds launch parameters only, never a secret.
- Changes apply at the next start; a running supervisor never reloads.
- The supervised state directory is `serve.state_dir`, defaulting to recall's
  state-directory rules without a flag. The global `--state-dir` flag is
  refused on every `recall supervise` action so a flag can never appear to move
  the supervised directory, and the directory reaches serve only as an
  explicit argument.

## 3. Single instance and the control directory

The control directory is resolved from `XDG_STATE_HOME` alone (default
`~/.local/state`), never from `supervisor.yaml`:

```
${XDG_STATE_HOME:-$HOME/.local/state}/recall/supervisor
```

Rationale: `stop` must work when the config is missing or broken, and a shell
script must be able to compute the same path. No recall-specific variable or
config key moves it.

It holds:

- **The single-instance lock** (`supervisor.lock`): a non-blocking exclusive
  `flock` held by `run` for its whole life. A second `run` that cannot take it
  starts nothing. The descriptor is close-on-exec, so no child holds the lock.
  `stop` takes the same lock while it stops orphaned children, so no
  supervisor starts underneath it.
- **The control record** (`control.json`): the running supervisor's PID,
  start identity, state directory and log directory. It is how `stop` and
  `restart` find the supervisor and its recorded children without a valid
  config. Readers identity-check the PID before trusting it.
- **The explicit-stop marker** (`stop`): set by `stop` before it signals
  anything. `run` refuses while it exists and never clears it; only a fresh
  start does. Only its presence matters, so a shell can test it with `[ -e ]`.
- **Restart requests** (`restart-<child>`): written by `restart`, consumed by
  the supervisor. Requests left by an earlier supervisor are discarded at
  start.
- **The respawn loop's lock and log** (`loop.lock`, `loop.log`): owned by the
  loop, not the supervisor (see §14).

## 4. Process identity, adoption and never-kill-unknown

- **Start identity.** Every recorded PID is paired with a start identity: the
  kernel boot ID plus the process's start time in clock ticks since boot. Same
  PID and same identity means the same process; PID reuse and reboots both
  change the identity. Zombies count as dead. Where `/proc` is unavailable no
  identity can be read, so nothing is adopted or signalled by PID.
- **Signal only what was started.** The supervisor and `stop` signal only
  their own direct children or a recorded PID whose identity still matches,
  and they re-check the identity immediately before each signal. No name or
  pattern matching is ever used to find a process.
- **Children outlive the supervisor.** Each child runs in its own process
  group, with stdin from `/dev/null` and stdout/stderr appended straight to its
  own log file (not a pipe), so it keeps running and logging when the
  supervisor dies.
- **Adoption.** At start the supervisor reads its durable state. A recorded
  child that is alive with its recorded identity is supervised again without
  a relaunch; the supervisor polls its liveness because it is not its parent.
  A recorded PID that is gone or now names another process counts as an exit
  with unknown status, is never signalled, and enters backoff. A corrupt or
  unreadable state file means nothing is adopted.
- **Stopping a child.** `SIGTERM` to the child's process group, then `SIGKILL`
  to the group after the stop grace (35 s, longer than serve's own 30 s drain).

## 5. Readiness and port ownership

A child is ready only when all of these hold:

1. it is alive with its start identity;
2. it, or a process in the group it leads, holds the LISTEN socket that a
   connection to `127.0.0.1:<port>` reaches — read from the kernel's TCP
   socket tables and matched by inode against the process's open
   descriptors;
3. the port answers HTTP (any response to `GET /`).

Liveness and ownership are re-checked after the probe. Rationale: an answer
on the port proves nothing about who answered. A foreign process holding
serve's port never makes serve ready and is never signalled; serve fails to
bind, exits, and backs off like any other exit. Ownership reading touches no
process, and a listener whose descriptors the supervisor cannot read is never
counted as owned.

## 6. Restart policy and child states

- An exit the supervisor did not request enters backoff. The delay is
  `min(2 s × 2^(n−1), 2 min)`, where `n` counts consecutive quick exits; a
  child that ran at least 5 minutes before exiting resets `n`.
- Every relaunch is counted, including adoption finding a recorded child gone
  and an operator `restart`. `restarts_last_hour` is the number of relaunches
  in the trailing hour, computed by the supervisor on every change and every
  heartbeat, never by readers. An operator restart also resets the
  consecutive-failure count.
- Each backoff decision is one supervisor log line with a stable shape:
  `<child> exited (<description>); backoff <delay>, next attempt at <time>`.
- Child state values: `waiting` (launched or adopted, not yet ready),
  `running` (ready), `backoff` (exited, relaunch pending), `not_started`
  (could not be launched; a reason is recorded), `stopped` (stopped on
  purpose), and `port_conflict` (defined in the schema; no current child
  produces it).

## 7. Durable state and heartbeat

- The state lives at `<state dir>/supervisor/state.json`, spelled by one path
  helper. There is exactly one writer and one reader; writes go to a file
  beside it, are synced and renamed, so a reader sees the old or the new file,
  never a partial one. Reads are size-capped and distinguish missing, corrupt
  and unreadable. The file holds no secret and no environment value.
- Schema growth is additive; the version changes only for an incompatible
  change.
- The heartbeat is written at start and then on every `heartbeat_interval`
  boundary measured from the start, never between boundaries.
- **Staleness rule.** The supervisor counts as running when the heartbeat has
  no clean-stop time and its last beat is no older than its staleness. The
  heartbeat carries its own interval and staleness, so readers never read
  `supervisor.yaml`. A clean stop (signal, `stop`, or context end) records
  the stop time after every child is stopped.
- A state write failure is logged once per run of failures and never stops
  supervision.

## 8. Status integration

The status surfaces report the durable state as a supervisor block. Its
fields and rendering are in the
[surface reference](../reference/surfaces.md#supervisor-block).

- **One struct, both surfaces.** The block is a field of the shared
  `availability.Status` struct, so `recall status --json` and `recall_status`
  emit it as part of the same JSON encoding of that struct. One-shot `recall status` reads the state
  directory it is given; `recall serve` reads the state directory it opened.
  For the same directory both produce the same block, and
  `CheckStatusEquivalence` compares it field by field like the path states.
- **Absent state, unchanged output.** A state directory with no supervisor
  state yields no block and no table line, so status output without a
  supervisor stays byte-identical to the commit 237ea59 goldens on both
  surfaces. With state, the block is the only difference: cutting it out
  leaves the golden bytes. Later additions to the status struct must keep both
  properties.
- **Pure read.** The block is a pure function of the recorded state plus the
  verdict. Only the verdict depends on the read time; times and counts
  (including `restarts_last_hour`) are copied as recorded, so two surfaces
  reading the same state differ only if the verdict flipped between reads.
  Children are sorted by name.
- **Staleness from the heartbeat.** The verdict applies the staleness rule
  (§7) with the staleness recorded in the heartbeat: `running`, or
  `not_running` for a recorded clean stop, a state with no recorded beat, or a
  beat older than that staleness.
  The reader never reads `supervisor.yaml`.
- **Status never fails on supervisor state.** The read goes through the same
  size-capped reader as the supervisor, inside a probe with the per-probe
  timeout and panic recovery. A corrupt, unreadable or wrong-version file, a
  timeout or a panic yields the `unreadable` verdict; the call still answers
  and the path states are unaffected.
- **Not an availability signal.** The block plays no part in the query and
  ingest path states, and the query and ingest refusal gates skip the
  supervisor read entirely, so queries and ingest writes never pay for it.

## 9. Operator protocol

- **stop:** set the marker; send `SIGTERM` to the identity-verified
  supervisor and wait, bounded, for it to stop its children and release the
  lock; if it ignores `SIGTERM` past the bound, `SIGKILL` it after an identity
  re-check; take the lock; stop every recorded child still alive with its
  identity (children orphaned by a supervisor that died); record them stopped.
- **restart:** refuse unless the control record names a live,
  identity-verified supervisor; write the request; send it `SIGUSR1`; wait,
  bounded, until the child's recorded PID changes. The supervisor stops the
  child and launches it at once, with no backoff.

## 10. Least privilege

- serve's environment is built from an empty set using one explicit
  allowlist. Each entry is a fixed value or a pass-through by exact name (only
  when set and non-empty). There is no prefix matching, nothing is inherited
  and nothing is unset from an inherited environment.
- No secret-bearing variable is on the allowlist, so the supervisor reads and
  passes no secret. The consequence is deliberate: supervised serve runs
  without the Slack tail.
- The state-directory variable is not on the allowlist; serve receives its
  directory only as an argument.
- The readiness probe ignores proxy variables and dials loopback only.

## 11. Logs and the 100 MB budget

- Every recall-supervised log writer keeps at most four files of at most
  4 MB: `<writer>.log` and `.1`–`.3`. Five writers are budgeted —
  `supervisor`, `serve` and `loop` (the respawn loop's `loop.log`, §14), plus
  `embedder` and `chunker`, reserved for writers that do not run yet — 80 MB
  in total, leaving 20 MB of headroom
  inside the 100 MB budget.
- The supervisor's own log rotates before a write would pass the cap, so its
  files never exceed it.
- A child writes straight to its log file, so the supervisor enforces the
  child's cap every second by copy-truncate. The child's live file can briefly
  pass the cap between checks; the headroom covers that.
- Child caps hold only while a supervisor runs. A child orphaned by a
  supervisor crash writes to its log uncapped until the next
  `recall supervise run` adopts it and resumes enforcement.
- A log failure is reported and never stops supervision or blocks a child; a
  child whose log cannot be opened runs with its output discarded.

## 12. Failure posture

The supervisor recovers no panics. A panic is a process-level fault and
crashes the supervisor by design. Its children are unaffected (separate
process groups, output to files), and the next `recall supervise run` adopts
them. See [Error handling](engineering-best-practices.md#error-handling).

## 13. Test seams

- **Injectable clock.** Every timer, sleep and timestamp goes through a clock
  interface; a fake clock fires timers when advanced, so backoff, heartbeat
  and stop-grace timing are tested without waiting.
- **Injectable policy, log limits and environment lookup** in the Go API only.
- **Fakes.** Process-level tests run the supervisor against a fake child that
  answers HTTP on a test-owned port.
- **The test-build hook.** Two link-time values, set only by test builds,
  replace the child executable and the stop grace. Production builds leave
  them empty.

Rationale for no production knob: no environment variable, config key or flag
can redirect the child executable, change the stop grace or move the log caps.
A knob that redirects which binary the supervisor launches would be a way to
run arbitrary code under recall's supervision; the link-time hook keeps that
out of every production binary.

## 14. Respawn loop and autostart

Layering, outermost first: recall's autostart entry runs the start command at
login; the start command starts the respawn loop; the loop keeps
`recall supervise run` running; the supervisor keeps its children running.
Each layer only restarts the one below it. The loop and start command are
recall's own bash scripts (`deploy/recall-supervise-loop`,
`deploy/recall-supervise-start`), written for recall and depending on no
other program's scripts or files.

- **Single instance.** The loop takes a non-blocking exclusive `flock` on
  `loop.lock` in the control directory (§3) before anything else and holds it
  for life. A second loop exits at once and starts nothing, so the start
  command and the autostart entry are idempotent. The lock is separate from
  `supervisor.lock`: the supervisor's own single-instance rule stays intact
  when a supervisor runs without the loop. The lock file is never removed, so
  two loops can never lock two different files at the same path.
- **The lock is never inherited.** The lock descriptor is closed for every
  command the loop runs, the supervisor above all. Rationale: children
  outlive the supervisor by design (§4); if one held the lock, an orphaned
  serve would keep a new loop from starting after the old loop died, and
  nothing would ever relaunch the supervisor.
- **Relaunch and backoff.** Every supervisor exit without the stop marker is
  relaunched, whatever the status. The delay starts at 2 s and doubles after
  each run shorter than 5 minutes, capped at 2 minutes; a run of 5 minutes or
  more resets it. The same shape as the child policy (§6) bounds a killed
  supervisor's absence to 2 minutes and keeps a supervisor that refuses its
  config from spinning. The loop learns which process ended from
  `wait -n -p`, so it never probes a dead supervisor's PID, which may have
  been reused (hence bash 5.1).
- **Explicit stop.** The loop is never signalled by `recall supervise stop`;
  stop sets the marker (§3) and stops the supervisor (§9). The loop checks
  the marker before each launch, after each supervisor exit and every poll
  interval while it waits out a delay, and exits 0 when it is set. Rationale:
  the marker is the one durable stop signal shared by the loop, `run` and
  shell scripts, and it works whether the supervisor is running or the loop
  is between launches. Neither the loop nor `run` clears it. It is cleared
  only by the start command, run by hand or by the autostart entry at login,
  or by the operator before a foreground `run`, with the removal guarded by
  `flock -n` on `loop.lock` (see the operator guide's
  [Run in the foreground](../operator/setup.md#run-in-the-foreground)). The
  guard matters because a loop winding down after a stop may not yet have
  seen the marker; removing it under that loop would let it relaunch a
  supervisor instead of exiting. The start command waits for the same lock
  for the same reason (below).
- **A signal to the loop ends only the loop.** `SIGTERM`, `SIGINT` or
  `SIGHUP` ends the loop and leaves a running supervisor and its children in
  place. A later loop's supervisor is refused by `supervisor.lock` (and backs
  off) while the old supervisor runs, and adopts its children once it is
  gone.
- **Detached start with a minimal environment.** The start command clears
  the stop marker (first waiting, bounded, for a loop still winding down
  after a stop to release `loop.lock`, so the old loop cannot miss the
  marker and relaunch), then starts the loop in a new session (`setsid`) with
  stdio on `/dev/null` and an environment built from empty: a fixed `PATH`
  and `LANG`, `HOME`, the XDG base-directory variables, `RECALL_STATE_DIR`,
  and exactly the variables the supervisor passes on to serve (§10). The
  supervisor receives the loop's environment unchanged. Rationale: the loop
  must not die with the terminal or session that started it, must not carry
  a session's secrets or unrelated variables into recall's processes, and
  must resolve the same control directory, config and state directory as the
  operator's later `stop` and `status`. The consequence is deliberate: a
  login start carries only what the desktop session sets.
- **The autostart entry runs the start command.** It is recall's own
  `.desktop` file and does nothing the operator's manual start does not, so
  a login clears a previous stop.
- **The loop's log** is `loop.log` in the control directory, the `loop`
  writer of the log budget (§11). The loop rotates before its own line would
  pass the cap and copy-truncates the file once the supervisor's appended
  stdout and stderr have pushed it past.

## 15. Install assets

`make install` installs the loop, the start command, the autostart entry and
the config template alongside the binary. The assets are tracked files in
`deploy/`, also embedded by the `deploy` package so tests check the same
bytes install copies.

- **Write-then-rename.** Each script, the autostart entry and the binary is
  written in full to a temporary file beside its destination and renamed
  over it. Rationale: bash reads a script incrementally while it runs, so
  rewriting the running loop's file in place could make it execute a mix of
  old and new text; a rename gives the destination a new inode, and a running
  loop keeps reading the old one. Every temporary file is prepared before the
  first rename, and a failure after it names what was already replaced.
- **recall's own autostart entry.** The tracked entry carries a placeholder
  for the install directory; install substitutes the absolute install
  directory, so no tracked file holds a user path. An install directory
  holding a character the quoted `Exec` line cannot carry literally (a
  newline, `"`, a backtick, `$`, `\` or `%`) is refused before anything is
  written. Install paths reach the recipe through its environment and are
  read literally, never as make or shell syntax.
- **Template only when absent.** `supervisor.yaml` is created from
  `deploy/supervisor.yaml` only when nothing exists at the config path, and
  the final move refuses to replace a file that appeared meanwhile. An
  operator's edited file, or a symlink, even a dangling one, is never
  overwritten or followed. Rationale: the config is operator-owned; install
  supplies a starting point only.
- **Install restarts nothing.** It never starts, stops or signals a process
  and never touches the control directory or the stop marker. Rationale:
  install may run while the supervisor is serving; taking the service down is
  the operator's decision. The documented restart step is
  `recall supervise stop`, then the start command.
- **Tests use test-owned locations only.** Install, loop and start-command
  tests override the install, autostart and config locations and `HOME` and
  the XDG variables with test-owned directories, so a test never writes the
  real autostart directory, config or control directory, and reap every
  process they start by PID. The loop has test-only timing overrides that
  shrink its delays to milliseconds; the start command and autostart entry
  never set them, and they are not operator settings.
