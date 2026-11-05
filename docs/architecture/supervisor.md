# Supervisor architecture

Scope: the design, invariants and rationale of recall's supervisor
(`recall supervise`, package `internal/supervise`), the respawn loop and start
command that keep it running, and the install assets that put them in place
(`deploy/`, `make install`). Operator usage — the
commands, the config keys, start order, port conflicts, relaunch timing, the
children's environment allowlists and the log files — is in the
[Supervisor operations](../operator/supervisor-operations.md);
the command synopsis and exit behaviour are in
[the surface reference](../reference/operator-commands.md#recall-supervise-cli-only).
Neither is repeated here.

---

## 1. Role and boundaries

- The supervisor is a CLI-only operator process. It manages the processes
  that serve MCP, so it is not itself an MCP tool, and it is not an agent
  capability. This is a documented parity exception (see the surface
  reference).
- `recall supervise run` launches its children from `supervisor.yaml` and
  keeps them running. The children are serve and its two sidecars, the
  embedder and the chunker (§16). The design is per-child throughout: the
  supervised set is one list, the durable state is keyed by child name,
  restart requests name a child, and each child has its own log writer.
- serve is launched as recall's own executable with explicit arguments only:
  `serve --state-dir <serve.state_dir> --mcp-port <serve.mcp_port>`. The
  sidecars are the configured `embedder.binary` and `chunker.binary`, run
  directly with explicit arguments. The supervisor runs no other program and
  no script.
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
3. the port answers its health check: for serve, any HTTP response to
   `GET /`; for the embedder, `GET /info` answering 2xx; for the chunker,
   `GET /health` answering 2xx (it answers 503 while its model loads). These
   are the endpoints serve's own sidecar probes use.

Liveness and ownership are re-checked after the probe. Rationale: an answer
on the port proves nothing about who answered. A foreign process holding
serve's port never makes serve ready and is never signalled; serve fails to
bind, exits, and backs off like any other exit. Ownership reading touches no
process, and a listener whose descriptors the supervisor cannot read is never
counted as owned.

## 6. Restart policy and child states

- An exit the supervisor did not request enters backoff. The delay is
  `min(2 s × 2^(n−1), 2 min)`, where `n` (`consecutive_failures`) counts
  consecutive quick exits. Only an exit after the child ran at least
  5 minutes and an operator `restart` reset `n`; becoming ready does not, and
  a supervisor restart carries `n` over.
- Every relaunch is counted, including adoption finding a recorded child gone
  and an operator `restart`. `restarts_last_hour` is the number of relaunches
  in the trailing hour, computed by the supervisor on every change and every
  heartbeat, never by readers.
- Each backoff decision is one supervisor log line with a stable shape:
  `<child> exited (<description>); backoff <delay>, next attempt at <time>`.
- **Held-back launches.** A sidecar launch the supervisor holds back (its
  port held by an unknown process, or no usable device for the embedder or
  for a chunker in a GPU mode, §16) is retried on the same schedule. Each
  held-back attempt counts as a
  quick failure for the delay but not as a relaunch, and leaves the last exit
  as it was; its log line is
  `<child> not launched (<reason>); backoff <delay>, next attempt at <time>`.
  The launch that follows a held-back attempt is a relaunch, even when no
  launch came before it, and the failure stays in `n` once that launch is
  ready.
- Child state values: `waiting` (launched or adopted, not yet ready),
  `running` (ready), `backoff` (exited, relaunch pending), `not_started`
  (not launched; a fixed reason is recorded), `stopped` (stopped on
  purpose), and `port_conflict` (a sidecar whose port an unknown process
  holds; produced for the sidecars only, never for serve).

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
- **Sidecars and degraded start.** The sidecar entries flow through the same
  state file and the same struct as serve's, so both surfaces show the same
  names and states. serve's degraded start is two keys on its entry,
  `started_degraded` and `missing_sidecars`, both omitted when unset, so the
  absent-state and golden properties above still hold. They describe serve's
  current process: they are cleared with the recorded process and carried
  over when that process is adopted. The embedder's selected device (§16)
  is the `device` key on its entry, under the same rules: omitted when no
  embedder process is recorded, cleared with it, carried over on adoption.
  The chunker's entry carries `device_mode` and, in a GPU mode, `device`
  under the same rules; a chunker adopted from a record with no mode shows
  none until it is relaunched.
- **Not an availability signal.** The block plays no part in the query and
  ingest path states, and the query and ingest refusal gates skip the
  supervisor read entirely, so queries and ingest writes never pay for it.

## 9. Operator protocol

- **stop:** set the marker; send `SIGTERM` to the identity-verified
  supervisor and wait, bounded, for it to stop its children and release the
  lock; if it ignores `SIGTERM` past the bound, `SIGKILL` it after an identity
  re-check; take the lock; stop every recorded child still alive with its
  identity (children orphaned by a supervisor that died), in reverse start
  order (serve, then the chunker, then the embedder); record them stopped.
- **restart:** refuse unless the control record names a live,
  identity-verified supervisor; write the request; send it `SIGUSR1`; wait,
  bounded, until the child's recorded PID changes. The supervisor stops only
  the named child and launches it at once, with no backoff. A sidecar launch
  that is held back (§6) makes `restart` fail with the recorded reason; the
  supervisor keeps retrying it under the backoff. Restarting serve also ends
  any readiness wait on serve (§16).

## 10. Least privilege

- Each child's environment is built from an empty set using that child's
  explicit allowlist. Each entry is a fixed value, a pass-through by exact
  name (only when set and non-empty), or a value the supervisor derives from
  `supervisor.yaml` or the launch (absent when its source is empty, except
  the chunker's `CUDA_VISIBLE_DEVICES`, set and empty in `cpu` mode, §16). There
  is no prefix matching, nothing is inherited and nothing is unset from an
  inherited environment. The sidecar-specific entries are covered in §16.
- No secret-bearing variable is on the allowlist, so the supervisor reads and
  passes no secret.
- serve reads the secrets file itself (see
  [engineering-best-practices.md — Secrets](engineering-best-practices.md#secrets)).
  Its allowlist passes the two variables that locate the file,
  `XDG_CONFIG_HOME` and `RECALL_SECRETS_FILE`, each by exact name and only
  when set and non-empty, so supervised serve and the operator's CLI
  resolve the same file. Both name a path, never a secret, and the
  supervisor never opens the file.
- `RECALL_CONNECTOR_BASE_URL`, the connectors' loopback-only base-URL
  test seam, is not on serve's allowlist, so supervised serve always
  calls the connectors' production URLs (see
  [ingester.md §1k](ingester.md#the-base-url-override)).
- The operator's `recall secrets check-exposure` searches the respawn
  loop's, the supervisor's and each child's argv and environment for the
  secrets file's values. It finds them only through recall-owned state
  (the control record, `state.json`, and the supervisor's parent holding
  `loop.lock`), never by process name or a `/proc` scan, and checks each
  process's identity before and after the read (`internal/supervise`
  `procread.go`). It only reads; it never signals a process.
- The state-directory variable is not on the allowlist; serve receives its
  directory only as an argument.
- The readiness probe ignores proxy variables and dials loopback only.

## 11. Logs and the 100 MB budget

- Every recall-supervised log writer keeps at most four files of at most
  4 MB: `<writer>.log` and `.1`–`.3`. Five writers are budgeted —
  `supervisor`, `loop` (the respawn loop's `loop.log`, §14) and the three
  children, `serve`, `embedder` and `chunker` — 80 MB in total, leaving 20 MB
  of headroom inside the 100 MB budget.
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
- **Injectable policy, log limits, environment lookup and device
  resolvers** (the embedder's and the chunker's) in the Go API only.
  In-process tests give each device resolver stand-in `nvidia-smi -L` text
  (or an error) through a listing function; no test runs the real
  `nvidia-smi` (§16).
- **Fakes.** Process-level tests run the supervisor against one fake child
  program that plays each role from its arguments (serve, the embedder or the
  chunker) and answers HTTP, including the sidecar health endpoints, on a
  test-owned port from the supervisor band (`testkit.PickSupervisorPort`;
  the `testkit/port_bands.go` header gives the band layout). Tests point
  `embedder.binary` and `chunker.binary` at it; a foreign fake holding a
  sidecar port stands in for an unknown holder.
- **The test-build hook.** Three link-time values, set only by test
  builds, replace serve's executable (recall's own), the program run as
  `nvidia-smi` for the device listings, and the stop grace. Production
  builds leave them empty. The stand-in `nvidia-smi` inherits the
  supervisor's environment, so a test picks its listing through a variable
  it sets there; production reads no such variable. A test build that left
  the `nvidia-smi` value empty would run the real one, so every test build
  sets it. The sidecars always run their configured
  binaries.

Rationale for no production knob: no environment variable, config key or flag
can redirect serve's executable or the device-listing program, change the
stop grace or move the log caps.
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

- **Single instance.** The loop takes an exclusive `flock` on `loop.lock` in
  the control directory (§3) before anything else, waiting at most half a
  second, and holds it for life. A second loop gives up after that wait and
  starts nothing, so the start command and the autostart entry are
  idempotent. Rationale for the wait: the start command probes the lock
  (taking and releasing it at once) while it waits for a new loop to take
  it, and that brief hold must not make the new loop give up. The lock is
  separate from `supervisor.lock`: the supervisor's own single-instance rule
  stays intact when a supervisor runs without the loop. The lock file is
  never removed, so two loops can never lock two different files at the same
  path.
- **The lock is never inherited.** The loop closes its lock descriptor
  for every child command. Each post-lock command-substitution shell
  closes it before doing other work; closing it only for an external
  command leaves the shell holding it. Rationale: a surviving descendant
  must not prevent a new loop from starting after the old loop dies.
- **Relaunch and backoff.** Every supervisor exit without the stop marker is
  relaunched, whatever the status. The delay starts at 2 s and doubles after
  each run shorter than 5 minutes, capped at 2 minutes; a run of 5 minutes or
  more resets it. The same shape as the child policy (§6) bounds a killed
  supervisor's absence to 2 minutes and keeps a supervisor that refuses its
  config from spinning.
- **Every supervisor exit is noticed.** The loop waits with `wait -n -p` for
  whichever of the supervisor and its poll sleeper ends first (hence
  bash 5.1). That alone can miss a supervisor killed by a signal (`SIGTERM`
  as much as `SIGKILL`): bash reaps it as soon as its `SIGCHLD` arrives, and
  drops it from its job table the next time it checks for finished jobs,
  which is when it starts to expand a command substitution and when a
  foreground command ends (the log-cap check expands one, rotation runs
  foreground commands). A supervisor killed before the loop starts a
  `$(...)`, or before or while a foreground command runs, is dropped then;
  one killed while a substitution runs is dropped at the next substitution
  or foreground command. Once it is dropped, `wait -n` reports only the
  sleeper and the loop would never relaunch. So before each wait the loop
  checks the supervisor's `/proc/<pid>/stat`, knowing it by parent PID and
  start time. The start time is recorded at the first check that can read
  the entry, and only when the entry's parent is the loop (the loop has no
  other child when it checks). The supervisor counts as gone only on a
  definite answer: the entry is missing, its parent is not the loop, or its
  start time differs (the PID was reused). An entry that exists but cannot
  be read is never taken as gone; the next poll asks again. Once it is gone,
  a plain `wait` on the PID returns the exit status bash kept, and the exit
  takes the normal relaunch path. Rationale: parent and start time keep a
  reused PID from being taken for the supervisor, a definite answer keeps a
  running supervisor from being taken for gone, and the check uses bash
  builtins only (no command, no command substitution), so it cannot itself
  cause the drop. Where there is no `/proc` the loop relies on `wait -n`
  alone.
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
  [Run in the foreground](../operator/supervisor-operations.md#run-in-the-foreground)). The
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
  and exactly the variables the supervisor passes on to serve (§10),
  including `RECALL_SECRETS_FILE`. The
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

- **Native VCS verification.** For `.git`-file checkouts, install uses the
  [private source copy](../operator/install.md#temporary-install-space) with
  its `.git` file replaced by a symlink to the real Git directory, because
  Go 1.26's VCS discovery requires a directory. `GIT_WORK_TREE` selects the
  copy and `GIT_OPTIONAL_LOCKS=0` prevents optional index writes. The copy's
  status must match the checkout gate before Go builds with
  `-buildvcs=true`. The binary's native `vcs.revision` and `vcs.modified`
  must match the accepted commit and gate verdict before replacement.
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

## 16. Sidecar children

The embedder (an embedding server on the GPU) and the chunker (an LLM server
on the CPU or a GPU, as `chunker.device_mode` says) are supervised children
like serve. The supervisor places both: it picks the embedder's GPU and
owns the chunker's device (see the chunker's device below and the operator
guide's [§5](../operator/setup.md#5-chunking-sidecar-chunker)). Operator
steps and the allowlist contents are in the operator guide's
[Children and start order](../operator/supervisor-operations.md#children-and-start-order),
[Port conflicts](../operator/supervisor-operations.md#port-conflicts) and
[Child environments](../operator/supervisor-config.md#child-environments).

- **Start order.** The embedder, then the chunker, then serve; shutdown runs
  in reverse, so serve drains before the sidecars it calls go away. Both
  sidecars get their loopback host and configured port as explicit
  arguments, since neither binary's own default port is recall's default.
- **Sidecars never gate serve.** serve's launch waits until both sidecars
  are ready or `readiness_bound` expires, whichever comes first. The bound
  is timed on the injectable clock from the supervisor's start. The wait also
  ends when serve is adopted or a serve restart is requested, and once serve
  has been launched it never applies again: every later serve relaunch is
  immediate. Rationale: serve without its sidecars still answers status, a
  chunker outage never affects queries, and serve's own availability probes
  report a sidecar down and pick it back up when it returns, with no serve
  restart. An embedder outage does refuse queries (every mode in open mode,
  semantic and hybrid in a connector deployment, per serve's
  [availability rules](../operator/availability.md#query-modes-while-the-query-path-is-down));
  holding serve would only add an outage of status on top. A broken model, GPU or port must never take
  status offline or need a serve restart to recover. The
  bound exists only so a normal cold start does not launch serve degraded
  for nothing.
- **Degraded start is recorded, not hidden.** A serve launched while a
  sidecar is not ready records `started_degraded` and the missing sidecars
  in start order, whether the bound expired or serve was relaunched while a
  sidecar was down (§8).
- **Independent restarts.** Each child has its own relaunch policy and
  backoff (§6). A sidecar's exit relaunches only that sidecar; serve is never
  stopped, signalled or relaunched because of a sidecar. Rationale: a
  sidecar crash must not cost serve's in-flight requests or its drain.
- **Port conflicts on sidecar ports.** Before every sidecar launch the
  supervisor reads the listeners on the sidecar's port (§5's socket-table
  reading). Any listener there is a port conflict, whoever owns it: the
  sidecar is recorded `port_conflict` with the port in its reason, no second
  sidecar is launched, the holder is never signalled, and the check repeats
  under the backoff (§6). Only start-time adoption (§4) takes over a running
  sidecar, and only the recorded, identity-matched process; a launch never
  adopts. Rationale: by the time a launch is due, the recorded process has
  exited or was stopped, so a listener on the port is not one the supervisor
  can vouch for. A port whose listeners cannot be
  read counts as free, and the sidecar's own bind decides. Rationale: the
  sidecar ports are common defaults other programs use, and never-kill-unknown
  (§4) holds on every port. serve's port keeps the §5 behaviour: serve fails
  to bind and backs off.
- **The embedder's device.** Before every embedder launch and relaunch
  the supervisor runs `nvidia-smi -L` and picks the device from that
  listing:
  - `embedder.device` set: that device, but only if the listing names it,
    as a GPU (`GPU-<uuid>`) or a MIG device (`MIG-<uuid>`). Hex case is
    ignored and the listed spelling is used.
  - `embedder.device` unset: the first MIG device in listing order, else
    the first GPU.

  The chosen UUID becomes the embedder's `CUDA_VISIBLE_DEVICES`, the line
  `embedder: device <uuid> (GPU <i>[, MIG device <j>])` goes to
  `supervisor.log`, and the launch records the device in the embedder's
  child state, from which both status surfaces show it (§8). The record
  belongs to the launched process: it is cleared with it and kept when the
  process is adopted.

  When no device can be used the embedder is not launched. It is recorded
  `not_started` with one of four fixed reasons, serve's readiness gate
  counts it as not ready (so serve starts degraded once `readiness_bound`
  expires), and the listing is taken again at each attempt under the
  backoff, like any held-back launch (§6):

  | Case | Reason |
  |------|--------|
  | `embedder.device` is set and a non-empty listing does not name it | `embedder.device is not listed by nvidia-smi -L` |
  | The listing names no GPU and no MIG device, including the driver's `No devices were found`, whether or not `embedder.device` is set | `nvidia-smi -L lists no GPU or MIG device` |
  | `nvidia-smi` is not found, exits non-zero, or does not finish within 10 s | `nvidia-smi -L could not be run` |
  | A GPU or MIG line is not in the current format, a MIG line comes before any GPU line, or the output passes 1 MiB | `nvidia-smi -L output is not in the recognised format` |

  The reasons name no device and no path; the underlying cause goes to
  `supervisor.log` only, because the reason is copied verbatim to both
  status surfaces. Causes include:
  - Non-zero exit: `<program> -L: exit status N: first output line
    "<line>"`, quoting the first non-blank line of stdout, else of
    stderr, or ending `: no output` when both are blank.
  - Unreadable listing: `line N not in the recognised format: "<line>"`,
    or `<program> -L: output longer than <bytes> bytes` past 1 MiB.
  - Timed out: `<program> -L: no result within 10s`.
  - Not found: `<program> -L: ` followed by the exec error.

  A quoted line is made one line and cut at 200 bytes, ending in `...`
  when cut.

  Design rules and their rationale:
  - **Re-evaluated at every launch.** MIG layouts and device UUIDs change
    when the GPU is repartitioned or the VM moves to another host. Taking
    the listing at each launch means the embedder follows the current
    layout with no config edit and no supervisor restart.
  - **Never a silent move.** An override that is not listed is never
    replaced by another device, and a failed or unreadable listing never
    falls back to a guess. Rationale: the operator pinned that device for
    a reason (for example, a MIG slice sized for the model); running on
    another one could take a GPU another program owns, and the status
    reason makes the problem visible instead.
  - **Never the CPU.** There is no path that launches the embedder without
    a device, and the supervisor never picks a CPU build. A resolver that
    succeeds with no UUID is treated as `lists no GPU or MIG device`.
    Rationale: the CPU embedder build wedged under the chunk-drain load,
    which is worse than a visible outage. The supervisor cannot see an
    embedder falling back to the CPU inside its own process; the
    operator's [GPU proof](../operator/provisioning-gpu.md#gpu-proof) catches that.
  - **No hard-coded UUID.** Device UUIDs are per host; nothing in recall
    names one. The only source of a device is the listing, optionally
    narrowed by `embedder.device`.
  - **MIG first.** A host with MIG enabled exposes its usable capacity as
    MIG devices; the parent GPU of a MIG-enabled card cannot run CUDA work
    itself.
  - **Current format only.** The parser accepts the current listing:
    `GPU <n>: <name> (UUID: GPU-<uuid>)` lines, each followed by its
    `MIG <profile> Device <n>: (UUID: MIG-<uuid>)` lines. The legacy MIG
    form (`MIG-GPU-<uuid>/<gi>/<ci>`) makes the whole listing unreadable,
    so the embedder is held back rather than run on the parent GPU. Other
    lines are ignored.
  - **Bounded and on the supervisor's PATH.** `nvidia-smi` is looked up on
    the supervisor's own `PATH` at each run (under the respawn loop that is
    `/usr/local/bin:/usr/bin:/bin`, §14), with no fixed-location fallback.
    The run is bounded at 10 s; it runs on the supervisor's event loop, so
    a hung `nvidia-smi` delays other supervision work by at most that long.
  - **Fails closed.** In the Go API a nil device resolver runs no program
    and refuses every embedder launch with `nvidia-smi -L could not be
    run`; `recall supervise run` wires the `nvidia-smi` resolver
    explicitly. A caller that forgets the resolver therefore never reaches
    the real `nvidia-smi` and never launches the embedder without a device.
- **The chunker's device.** `chunker.device_mode` places the chunker:
  `cpu` (the default), `dedicated` (a GPU or MIG device of its own) or
  `shared` (the embedder's device). The supervisor owns the placement. It
  appends `--n-gpu-layers` after `chunker.args` (`0` in `cpu`, `999` in a
  GPU mode) and always sets the chunker's `CUDA_VISIBLE_DEVICES`: empty in
  `cpu`, which hides every CUDA device even from a CUDA build, and the
  chosen UUID in a GPU mode. That variable hides CUDA devices only, and a
  build on another GPU backend (Vulkan, SYCL) ignores it, so the supported
  chunker builds are llama.cpp's CPU build and a CUDA build. The config
  loader refuses any llama-server device flag in `chunker.args` that could
  contradict the mode (`cpu` tolerates only the values that keep the
  chunker on the CPU). Rationale: a CUDA build of
  llama-server offloads layers to a visible GPU by default, so with the
  device left to `chunker.args` a binary swap could silently move the
  chunker onto, and into contention with, the embedder's device. With the
  supervisor's flag last and the device variable always set, the mode
  alone decides.

  In `cpu` mode no listing is taken, so a host with no GPU or driver runs
  the default chunker. In a GPU mode, before every chunker launch the
  supervisor runs `nvidia-smi -L` once (the same lookup, bound and parser
  as the embedder's) and computes the embedder's pick from that listing:
  - `shared`: the chunker gets the embedder's pick, and the embedder's
    four reasons when there is none.
  - `dedicated`: a failed embedder pick is the chunker's reason too, since
    nothing can be kept apart from an unknown device. Otherwise the
    chunker gets `chunker.device` when the listing names it and it does
    not overlap the embedder's pick, or with no `chunker.device`, the first
    device in device order that does not overlap it. Device order is the
    MIG devices in listing order, then the whole GPUs that have no MIG
    device, so a GPU with MIG devices is never picked whole (see MIG first
    above).

  Two devices overlap when they are the same device (UUIDs compared
  ignoring case) or one is a MIG device of the other; two MIG devices of
  one GPU do not. The chosen device is logged as
  `chunker: device <uuid> (GPU <i>[, MIG device <j>])`, after
  `chunker: device_mode <mode>`, which each launch attempt that reaches
  device placement logs (an attempt held back by a port conflict, see
  above, ends before it). The
  launch records the mode and, in a GPU mode, the device in the chunker's
  child state, cleared with the process and kept on adoption (§8).

  A chunker that cannot be placed is `not_started`, held back like the
  embedder (§6), with the embedder's reasons or one of three of its own:

  | Case (`dedicated`) | Reason |
  |------|--------|
  | `chunker.device` is set and the listing does not name it | `chunker.device is not listed by nvidia-smi -L` |
  | `chunker.device` overlaps the embedder's pick | `chunker.device overlaps the embedder's device` |
  | `chunker.device` is unset and every device overlaps the embedder's pick | `nvidia-smi -L lists no GPU or MIG device besides the embedder's` |

  Design rules and their rationale:
  - **Never a silent move.** A GPU-mode chunker is never launched on the
    CPU, and a `dedicated` one never on the embedder's device. Rationale:
    a CPU fallback would hide the misconfiguration behind a chunker tens
    of times slower and a growing backlog, and an unasked-for move onto
    the embedder's device would make it compete for that device's memory
    and compute; the status reason makes the problem visible instead.
    Sharing is the explicit `shared` mode, and the config loader refuses a
    `chunker.device` equal to `embedder.device`, which would ask for it
    under the wrong name.
  - **Its own listing.** The chunker's placement is computed from its own
    listing at its own launch and never read from the embedder's recorded
    device. Rationale: the placement then depends only on the config and
    one listing, so it is the same whichever sidecar launched first or
    was relaunched since.
  - **Co-residence, not turn-taking.** In `shared` mode both sidecars stay
    resident and run concurrently; nothing arbitrates between them or
    swaps either out. Rationale: both fit when the device holds the
    embedder's peak plus the chunker's steady 6 GB. TEI's peak grows with
    the square of its `--max-batch-tokens` and recurs at warm-up and on
    every input of that many tokens or more. Measured on a 24 GB MIG
    device with the embedder at `--max-batch-tokens 4096`, the pair peaked
    at about 14 GB under full
    concurrent load, both kept making progress with no errors, and each
    ran slower than alone. At 8192, the documented value when the
    embedder has its device to itself, the embedder alone peaks at about
    20 GB and the pair does not fit. So the fit is the operator's
    `embedder.args`, not supervisor sequencing: starting the chunker only
    after the embedder's warm-up would not help, since the next long input
    reaches the same peak. A device too small for both is the operator's
    cue for `dedicated` or `cpu`.
  - **Fails closed.** A nil chunker device resolver in the Go API runs no
    program and refuses every GPU-mode chunker launch with
    `nvidia-smi -L could not be run`; a `cpu` chunker never consults it.
    `recall supervise run` wires the `nvidia-smi` resolver explicitly.
- **Environment model.** Every child's allowlist is built from scratch
  (§10).
  - serve's TEI and LLM endpoints are derived from `embedder.port` and
    `chunker.port` as loopback URLs, so serve always talks to the sidecars
    this supervisor runs, on whatever ports they are configured on. They are
    not pass-throughs, so the start command does not carry them.
  - The embedder's `HF_ENDPOINT` is fixed to a closed loopback URL.
    Rationale: the embedder honours no offline switch and, at every start,
    looks up on the model hub any `sentence_*_config.json` file its cache
    lacks. With the hub endpoint closed by construction, that lookup fails
    locally and at once, so a sidecar start needs no network and can never
    download into the cache.
  - Only the sidecars get a library search path, each only its own
    `runtime_lib_dir` (`embedder.runtime_lib_dir`,
    `chunker.runtime_lib_dir`). No entry can carry a CUDA `compat`
    directory, and the config loader refuses either `runtime_lib_dir` when
    it directly holds a `libcuda.so*` entry, which every `compat` directory
    does. Rationale: a forward-compatibility `libcuda` shadows the host
    driver's, and a mismatch with the kernel driver breaks GPU start-up.
  - Both sidecars get `HOME` passed through, the chunker in every mode,
    `cpu` included. Rationale: the GPU driver keeps its per-user compute
    cache (`~/.nv/ComputeCache`) there, so a CUDA build without native
    kernels for its GPU compiles them at its first launch and reuses them
    afterwards instead of recompiling them at every launch.
  - The chunker gets `HOME`, a fixed `PATH` and `LANG`, its library search
    path and its `CUDA_VISIBLE_DEVICES` (see the chunker's device above).
- **The model cache is never written.** The supervisor writes nothing into
  the embedder's hub cache; in particular it never writes a stub
  `sentence_*_config.json`. Rationale: a stub's `max_seq_length` would
  silently cap how much text is embedded, with no error anywhere.
- **Status.** Sidecar child state, serve's degraded start, the embedder's
  selected device and the chunker's device mode and device reach
  `recall status` and `recall_status` through the shared struct (§8). The
  CLI table renders the degraded start in serve's `DETAIL`, the device in
  the embedder's, and in the chunker's `cpu` for the `cpu` mode or its
  device for a GPU mode.
