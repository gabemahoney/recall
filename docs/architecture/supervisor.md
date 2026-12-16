# Supervisor architecture

Scope: the design, invariants and rationale of the supervisor (`recall
supervise`, `internal/supervise`), the respawn loop and start command, and
their install assets (`deploy/`, `make install`). Operator usage is in
[supervisor-operations.md](../operator/supervisor-operations.md) and
[supervisor-config.md](../operator/supervisor-config.md); the synopsis and
exit behaviour in
[operator-commands.md, recall supervise](../reference/operator-commands.md#recall-supervise-cli-only).

---

## 1. Role and boundaries

- The supervisor is a CLI-only operator process. It manages the processes
  that serve MCP, so it is not an MCP tool or an agent capability: a
  documented parity exception (see the surface reference).
- `recall supervise run` keeps serve and, while semantic search is on, its
  two sidecars running: the embedder and the chunker (§16). The design is
  per-child: one list, state keyed by child name, restart requests naming
  a child, one log writer per child.
- serve is recall's own executable with explicit arguments only
  (`serve --state-dir <serve.state_dir> --mcp-port <serve.mcp_port>`); the
  sidecars are `embedder.binary` and `chunker.binary`, run directly. The
  supervisor runs no other program and no script.
- `cmd/recall` binds and renders the CLI; every behaviour lives in
  `internal/supervise` and the path helpers in `internal/config`.
  `internal/supervise` imports only `internal/config` and the standard
  library, so status readers can import it without a cycle.

## 2. Config invariants

- One path helper resolves `supervisor.yaml`; nothing else spells the path.
- The file is loaded and validated in full before any child starts. A missing
  or invalid file starts nothing, creates no state directory, and produces one
  line naming the file and a fixed problem label, never a configured value or
  parser text.
- The file holds launch parameters only, never a secret.
- Changes apply at the next start; a running supervisor never reloads its
  config or semantic-search snapshot (§16).
- The supervised state directory is `serve.state_dir`, defaulting to recall's
  state-directory rules. The global `--state-dir` flag is refused on every
  `recall supervise` action, so a flag can never appear to move the
  supervised directory, and the directory reaches serve only as an argument.

## 3. Single instance and the control directory

The control directory is resolved from `XDG_STATE_HOME` alone, never from
`supervisor.yaml`:

```
${XDG_STATE_HOME:-$HOME/.local/state}/recall/supervisor
```

Rationale: `stop` must work when the config is missing or broken, and a shell
script must be able to compute the same path. No recall-specific variable or
config key moves it. It holds:

- **The single-instance lock** (`supervisor.lock`): a non-blocking exclusive
  `flock` held by `run` for life; a second `run` starts nothing. The
  descriptor is close-on-exec, so no child holds it. `stop` takes the same
  lock while it stops orphaned children, so no supervisor starts underneath.
- **The control record** (`control.json`): the running supervisor's PID,
  start identity, state directory and log directory, so `stop` and `restart`
  find it without a valid config. Readers identity-check the PID first.
- **The explicit-stop marker** (`stop`): set by `stop` before it signals
  anything. `run` refuses while it exists and never clears it. Only its
  presence matters, so a shell can test it with `[ -e ]`.
- **Restart requests** (`restart-<child>`): written by `restart`, consumed by
  the supervisor; requests left by an earlier supervisor are discarded.
- **The respawn loop's lock and log** (`loop.lock`, `loop.log`), owned by the
  loop (§14).

## 4. Process identity, adoption and never-kill-unknown

- **Start identity.** Every recorded PID is paired with the kernel boot ID
  plus the process's start time in clock ticks. Same PID and identity means
  the same process; PID reuse and reboots change it. Zombies count as dead.
  Without `/proc`, nothing is adopted or signalled by PID.
- **Direct signals use verified identities.** The supervisor and `stop`
  send direct PID/process-group signals only to their own children or a
  recorded PID whose identity still matches, re-checked immediately before
  each signal. No name or pattern matching is used to find a process for
  these signals. Stop may also request that systemd stop the one installed
  `recall-supervise.service` unit (§14).
- **Children outlive the supervisor.** Each child runs in its own process
  group, stdin from `/dev/null`, stdout and stderr appended straight to its
  own log file (not a pipe), so it keeps running and logging when the
  supervisor dies.
- **Adoption.** At start, an enabled recorded child alive with its identity is
  supervised again without a relaunch (liveness polled). A recorded PID gone
  or naming another process is an exit with unknown status, never signalled,
  and enters backoff; a corrupt or unreadable state file adopts nothing.
  Disabled sidecars instead undergo §16's verified cleanup.
- **Stopping a child.** `SIGTERM` to its process group, then `SIGKILL` after
  the stop grace (35 s, longer than serve's own 30 s drain).

## 5. Readiness and port ownership

A child is ready only when all of these hold:

1. it is alive with its start identity;
2. it, or a process in its group, holds the LISTEN socket a connection to
   `127.0.0.1:<port>` reaches, read from the kernel's TCP socket tables and
   matched by inode against the process's open descriptors;
3. the port answers its health check: for serve, any HTTP response to
   `GET /`; for the embedder, `GET /info` 2xx; for the chunker, `GET /health`
   2xx (503 while its model loads). These are serve's own sidecar probes.

Liveness and ownership are re-checked after the probe. Rationale: an answer
on the port proves nothing about who answered. A foreign process on serve's
port never makes serve ready and is never signalled; serve fails to bind,
exits and backs off. Ownership reading touches no process, and a listener
whose descriptors cannot be read is never counted as owned.

## 6. Restart policy and child states

The restart policy applies to enabled children; off sidecars follow §16.

- An exit the supervisor did not request enters backoff:
  `min(2 s × 2^(n−1), 2 min)`, where `n` (`consecutive_failures`) counts
  consecutive quick exits. Only an exit after at least 5 minutes of running,
  and an operator `restart`, reset `n`; becoming ready does not, and a
  supervisor restart carries `n` over.
- Every relaunch is counted, including adoption finding a child gone and an
  operator `restart`. `restarts_last_hour` is computed by the supervisor on
  every change and heartbeat, never by readers.
- Each backoff decision is one log line:
  `<child> exited (<description>); backoff <delay>, next attempt at <time>`.
- **Held-back launches.** A sidecar launch held back (foreign port holder or
  no usable device, §16) is retried on the same schedule: a quick failure for
  the delay but not a relaunch, the last exit kept, logged as
  `<child> not launched (<reason>); backoff <delay>, next attempt at <time>`.
  The launch that follows is a relaunch, and the failure stays in `n`.
- Child states: `waiting` (launched or adopted, not ready), `running`
  (ready), `backoff`, `not_started` (with a fixed reason), `stopped` (on
  purpose), `port_conflict` (sidecars only), and `off` (sidecars disabled by
  the startup switch).

## 7. Durable state and heartbeat

- The state lives at `<state dir>/supervisor/state.json`, spelled by one path
  helper, with one writer and one reader. Writes are synced and renamed into
  place, so no reader sees a partial file; reads are size-capped and tell
  missing, corrupt and unreadable apart. It holds no secret or environment
  value, and grows additively (the version changes only when incompatible).
- The heartbeat is written at start and on every `heartbeat_interval`
  boundary from the start, never between boundaries.
- **Staleness rule.** The supervisor counts as running when the heartbeat has
  no clean-stop time and its last beat is no older than its staleness. The
  heartbeat carries its own interval and staleness, so readers never read
  `supervisor.yaml`. A clean stop records the stop time after every enabled
  child is stopped; off rows stay off (§16).
- A state write failure is logged once per run of failures and never stops
  supervision.

## 8. Status integration

The status surfaces report the durable state as a supervisor block
([surfaces.md, Supervisor block](../reference/surfaces.md#supervisor-block)).

- **One struct, both surfaces.** The block is a field of the shared
  `availability.Status`, so both status surfaces emit the same encoding.
  One-shot status reads the directory it is given, serve the one it opened;
  `CheckStatusEquivalence` compares the block field by field.
- **Absent state, unchanged output.** No supervisor state means no block and
  no table line, so output without a supervisor stays byte-identical to the
  pre-supervisor goldens on both surfaces; with state, cutting the block out
  leaves those bytes. Later additions to the status struct must keep both
  properties.
- **Pure read.** The block is a pure function of the recorded state plus the
  verdict, children sorted by name. Only the verdict depends on the read
  time: §7's rule gives `running`, or `not_running` for a clean stop, no beat,
  or a stale beat.
- **Status never fails on supervisor state.** The size-capped read runs in a
  probe with the per-probe timeout and panic recovery; a corrupt, unreadable
  or wrong-version file, a timeout or a panic yields `unreadable`.
- **Process-scoped keys.** serve's `started_degraded` and
  `missing_sidecars`, the embedder's `device`, and the chunker's
  `device_mode` and `device` are omitted when unset, cleared with the
  recorded process and carried over on adoption.
- **Not an availability signal.** The block plays no part in the query and
  ingest path states, and their refusal gates skip the supervisor read, so
  queries and ingest never pay for it.

## 9. Operator protocol

- **stop:** set the marker; `SIGTERM` the identity-verified supervisor;
  request the installed unit stop (§14); wait, bounded, for the supervisor
  to stop its children and release the lock; past the bound, `SIGKILL` it
  after an identity re-check; take the lock; stop every
  recorded child still alive with its identity, in reverse start order
  (serve, chunker, embedder); record enabled children stopped, leaving off
  rows unchanged (§16).
- **restart:** refuse unless the control record names a live,
  identity-verified supervisor, then refuse a child recorded off (§16)
  before writing a request or signalling. Otherwise write the request;
  send `SIGUSR1`; wait, bounded, until the child's recorded PID changes.
  The supervisor stops only
  that child and relaunches it at once, with no backoff. A held-back sidecar
  launch (§6) makes `restart` fail with the recorded reason while the
  supervisor keeps retrying. Restarting serve ends any readiness wait (§16).

## 10. Least privilege

- Each child's environment is built from an empty set using its explicit
  allowlist: fixed values, pass-throughs by exact name (only when set and
  non-empty), and values derived from `supervisor.yaml` or the launch (absent
  when the source is empty, except the chunker's `CUDA_VISIBLE_DEVICES`, set
  and empty in `cpu` mode). No prefix matching, nothing inherited. The lists
  are in [supervisor-config.md, Child environments](../operator/supervisor-config.md#child-environments).
- No secret-bearing variable is on any allowlist; the supervisor reads and
  passes no secret. serve reads the secrets file itself
  ([engineering-best-practices.md, Secrets](engineering-best-practices.md#secrets));
  its allowlist passes only `XDG_CONFIG_HOME` and `RECALL_SECRETS_FILE`,
  which locate the file, so supervised serve and the operator's CLI resolve
  the same one.
- `RECALL_CONNECTOR_BASE_URL`, the connectors' loopback-only test seam, is
  not on serve's allowlist, so supervised serve always calls production URLs
  ([ingester-slack.md](ingester-slack.md#the-base-url-override)).
- `RECALL_SQLITE_COMPILE_CACHE_DIR` is an exact-name pass-through to serve
  only, for the optional [SQLite compilation cache](../operator/serve.md#sqlite-compilation-cache).
  Its native-code contents require a private, trusted directory.
- `recall secrets check-exposure` searches the loop's, the supervisor's and
  each child's argv and environment for the secrets file's values, finding
  them only through recall-owned state (control record, `state.json`, the
  `loop.lock` holder), never by name or `/proc` scan; it checks identity
  around each read (`procread.go`) and never signals.
- The state-directory variable is not on the allowlist; serve gets its
  directory only as an argument. The readiness probe ignores proxy variables
  and dials loopback only.

## 11. Logs and the 100 MB budget

- Every recall-supervised log writer keeps at most four files of at most
  4 MB (`<writer>.log`, `.1`–`.3`). Five writers (`supervisor`, `loop` (§14),
  `serve`, `embedder`, `chunker`) take 80 MB, leaving 20 MB of headroom in
  the 100 MB budget.
- The supervisor's own log rotates before a write would pass the cap.
- A child writes straight to its file, so the supervisor enforces its cap
  every second by copy-truncate (the headroom covers the overshoot); an
  orphaned child writes uncapped until the next `run` adopts it or stops it
  as an off sidecar (§16).
- A log failure never stops supervision or blocks a child; a child whose log
  cannot be opened runs with its output discarded.

## 12. Failure posture

The supervisor recovers no panics: a panic is a process-level fault and
crashes it by design. Its children are unaffected (separate process groups,
output to files), and the next `recall supervise run` applies §4's adoption
and cleanup rules. See
[engineering-best-practices.md, Error handling](engineering-best-practices.md#error-handling).

## 13. Test seams

Clock, policy, log limits, environment lookup and device resolvers are
injectable in the Go API. Three link-time values, set only by test builds,
replace serve's executable, the `nvidia-smi` program and the stop grace;
every test build sets the `nvidia-smi` one, so no test runs the real one.
No environment variable, config key or flag can do any of this to the
supervisor in production, because a knob redirecting which binary is launched
would run arbitrary code under recall's supervision (loop timing: §15).

## 14. Respawn loop and autostart

Layering, outermost first: systemd starts and, on failure, restarts the
service's respawn loop through the start command. The loop keeps
`recall supervise run` running; the supervisor keeps its children running.
Each layer restarts only the one below. Boot with lingering starts the user
manager and its enabled service; desktop autostart runs the ordinary start
command at login. Manual and desktop launches use a transient scope with
no restart policy. The loop and start command are
recall's own bash scripts (`deploy/recall-supervise-loop`,
`deploy/recall-supervise-start`), depending on no other program's files
except that `deploy/recall-supervise-start` may query and use the
systemd user-manager client. It reads `XDG_RUNTIME_DIR` and
`DBUS_SESSION_BUS_ADDRESS` only for those calls; neither variable reaches
the loop, supervisor or serve. The installed unit also consumes systemd's
`MAINPID` substitution only as a stop-action ownership guard, passed as a
command argument; it never enters the loop, supervisor or serve.
`recall supervise stop` may also list the load state of the one installed
`recall-supervise.service` user unit and, only when the manager is reachable
and the unit loaded, issue `systemctl --user --no-block stop` for that unit
to cancel pending recovery. Its client environment is limited to `HOME`,
fixed `PATH`/`LANG` and the same two connection variables; no other unit,
mutating verb or manager variable is permitted. Each of the two client
calls has a 5 s deadline and 1 s pipe-cleanup bound. Missing clients, an
unreachable manager or a unit not loaded leave stop's result unchanged.
The read-only `list-units --all --plain --no-legend` query is restricted to
that name and does not load an otherwise unloaded unit.

- **Single instance.** The loop first takes an exclusive `flock` on
  `loop.lock`, waiting at most half a second (the start command probes the
  lock while waiting for a new loop), and holds it for life; a second loop
  starts nothing, so start and autostart are idempotent. The lock is
  separate from `supervisor.lock`, and the file is never removed, so two
  loops can never lock two different files at one path.
- **The lock is never inherited.** Every child command and post-lock
  command-substitution shell closes the descriptor, so a surviving
  descendant cannot block a new loop.
- **Relaunch and backoff.** Every supervisor exit without the stop marker is
  relaunched. The delay starts at 2 s and doubles after each run shorter than
  5 minutes, capped at 2 minutes; a 5-minute run resets it. This bounds a
  killed supervisor's absence and keeps a refused config from spinning.
- **Every supervisor exit is noticed.** The loop waits with `wait -n -p`
  (bash 5.1) for the supervisor or its poll sleeper. bash can drop a
  signal-killed child from its job table at the next command substitution or
  foreground command, so before each wait the loop checks `/proc/<pid>/stat`
  with builtins only, knowing the supervisor by parent PID and the start time
  first read while the loop is its parent. Only a definite answer (entry
  missing, parent or start time changed) counts as gone; a plain `wait` then
  returns the kept status. Without `/proc` the loop relies on `wait -n`.
- **Explicit stop.** `recall supervise stop` does not signal the loop by PID.
  It sets the marker (§3), signals the recorded supervisor (§9), then queues
  the installed unit stop before waiting for shutdown. Thus manager-client
  stalls cannot delay that first signal. The queued stop may let systemd
  signal the loop after ExecStop. `--no-block` avoids waiting on the stop job
  from its own ExecStop or while another stop waits for `supervisor.lock`. A manager
  refusal is reported after ordinary cleanup, with the marker retained.
  The loop checks the marker
  before each launch, after each exit and at every poll of a delay, and exits
  0 when set. Only the start command or the operator before a foreground
  `run` clears it, guarded by `flock -n` on `loop.lock`
  ([supervisor-operations.md, Run in the foreground](../operator/supervisor-operations.md#run-in-the-foreground)),
  because clearing it under a winding-down loop would let that loop relaunch.
- **A signal to the loop ends only the loop.** `SIGTERM`, `SIGINT` or
  `SIGHUP` leaves a running supervisor and its children in place; a later
  loop's supervisor is refused by `supervisor.lock` until the old one is
  gone, then applies §4's adoption and cleanup rules.
- **Detached start with a minimal environment.** The start command clears
  the marker (first waiting, bounded, for a winding-down loop to release
  `loop.lock`), then starts the loop with `setsid`, stdio on `/dev/null`, and
  an environment built from empty: a fixed `PATH` and `LANG`, `HOME`,
  `XDG_STATE_HOME`, `XDG_CONFIG_HOME`, `XDG_DATA_HOME`, `RECALL_STATE_DIR`,
  and exactly the variables the supervisor passes to serve (§10), including
  the optional SQLite cache path. The supervisor receives the loop's
  environment unchanged. This detaches the
  loop from the terminal without carrying session secrets, while resolving
  the same directories and config as a later `stop` and `status`.
- **Optional cgroup placement.** With both systemd clients present and a
  successful `systemctl --user show --property=Version --value` query, the
  start command enters a fresh `systemd-run --user --scope` in
  `background.slice` before `setsid`. This separates the loop and its
  descendants from the starter's cgroup. No persistent unit or restart
  policy is involved in this manual/desktop path; the scope lasts while any
  member remains. The client
  environment is built from empty with `HOME`, fixed `PATH` and `LANG`, and
  the two connection variables above when nonempty. The loop's later
  `env -i` discards that environment and any manager additions. Arguments
  remain literal: clients advertising `--expand-environment` get
  `--expand-environment=no`; legacy scope clients receive the same argv
  without that option. Each client call has a 5 s timeout and 1 s kill grace,
  never a runtime limit on the loop. Missing clients or an unreachable
  manager produce a warning and a direct `setsid` launch, which remains
  exposed to a kill of the starter's cgroup. A reachable manager's setup or
  placement failure is an error, with no direct fallback. An already-running
  loop is neither queried for placement nor moved. Placement does not
  protect against killing recall's own scope or a common ancestor, user
  manager shutdown, all-user logout or reboot, and enables no boot start.
- **Boot service.** The installed `recall-supervise.service` uses
  `Type=simple`, `Slice=background.slice` and `ExecStart` of the installed
  start command with `--service`. That explicit mode uses the same marker
  and lock checks and environment allowlist, then execs the loop in the
  foreground, without `setsid`, a scope, or manager client calls. It needs
  no service-detection environment or `/proc` reads. `Restart=on-failure`
  and `RestartSec=30s` let the manager restart only the loop after failure,
  including SIGKILL of its cgroup, while the manager remains alive.
  `KillMode=process` preserves descendants when only
  the loop is signalled. Intentional active-unit stop, including user-manager
  shutdown, first runs the absolute installed `recall supervise stop`
  through `ExecStop`. The unit uses systemd's `MAINPID` substitution as a
  stop guard; if its main process already exited, the command is skipped.
  This keeps an already-running no-op start from stopping a manual loop.
  The shell receives the PID and executable as separate arguments and
  never evaluates the installed path as shell source. The stop command sets
  the marker and requests ordered shutdown of the supervisor and recorded
  children. For an explicit unit stop with the user manager alive,
  `TimeoutStopSec=240s` exceeds Stop's worst existing wait budget: 60 s
  supervisor wait, 10 s after escalation, then three children at 35 s grace
  plus 10 s kill wait each (205 s), plus at most 12 s for the manager calls
  (217 s total). At reboot, shutdown or logout that stops the user manager,
  Ubuntu/Debian's systemd package sets the enclosing `user@<uid>.service`
  limit to 5 s via `user@.service.d/timeout.conf` (`TimeoutStopSec=5`),
  overriding upstream's 120 s. Its `KillMode=mixed` sends SIGTERM to the
  manager, then SIGKILL to every remaining cgroup process at the deadline,
  including recall's stop command and all its processes. Recall's unit cannot
  extend that limit. The budget test covers only the inner timeout.
  A cutoff may leave the marker, stale child/control state and no clean-stop
  heartbeat; serve may not drain or close its store. Next start clears the
  marker, rejects dead PID identities and relaunches through normal backoff
  (§4); serve reopens its store with its existing
  [upgrade recovery](model-upgrade.md#7-crash-safety).
  A deliberate stop lasts until the next start or boot. Loop signal handlers
  and manual-start behavior are unchanged.
  Clean explicit stop and an initial stop marker yield loop exit 0; a
  start-command no-op also exits 0, so none triggers on-failure recovery.
  The loop's HUP/INT/TERM handlers exit 129/130/143; setup refusals exit 1,
  and losing its lock acquisition exits 3. These nonzero statuses, and an
  unhandled SIGKILL, qualify for recovery. A supervisor exit alone stays
  within the loop's own backoff policy. The unit adds no start-limit overrides;
  the 30 s delay spaces recovery attempts. `ManagedOOMPreference=avoid` requests lower
  oomd victim priority; user-manager cgroups may ignore it depending on
  systemd version/configuration and ownership. It is not OOM immunity.
  Boot and login contend for the same lock; the loser starts no supervisor.
  An already-held lock makes the service start exit 0 and become inactive.
  Lingering, enabled explicitly by the operator, starts the user manager at
  boot without login. The unit does not import shell environment settings.
- **The autostart entry runs the start command** and does nothing a manual
  start does not, so a login clears a previous stop.
- **The loop's log** is `loop.log`, the `loop` writer of §11: rotated before
  its own line would pass the cap, copy-truncated once the supervisor's
  appended output pushes it past.

## 15. Install assets

`make install` installs the loop, start command, autostart entry, user unit
and config template alongside the binary, in their respective directories.
They are tracked files in `deploy/`,
also embedded by the `deploy` package so tests check the bytes install
copies. Where each goes is in [install.md, Supervisor assets](../operator/install.md#supervisor-assets).

- **Native VCS verification.** For `.git`-file checkouts, install builds from
  the private source copy ([install.md, Temporary install space](../operator/install.md#temporary-install-space))
  with its `.git` file replaced by a symlink to the real Git directory
  (Go 1.26's VCS discovery needs a directory), selected by `GIT_WORK_TREE`
  with `GIT_OPTIONAL_LOCKS=0`. The copy's status must match the checkout gate
  before Go builds with `-buildvcs=true`, and the binary's `vcs.revision` and
  `vcs.modified` must match the accepted commit and verdict before
  replacement.
- **Write-then-rename.** Each script, the user unit, the autostart entry and
  the binary is written in full beside its destination and renamed over it, because bash
  reads a running script incrementally. Every temporary file is prepared
  before the first rename; a later failure names what was already replaced.
- **The autostart entry** carries a placeholder install replaces with the
  absolute install directory, so no tracked file holds a user path. A
  directory with a character the quoted `Exec` line cannot carry (newline,
  `"`, backtick, `$`, `\`, `%`) is refused before anything is written;
  install paths reach the recipe through its environment, read literally.
- **Service enablement.** A relative symlink in the user unit directory's
  `default.target.wants` enables the unit for the next manager startup.
  Both unit and link replace older versions by rename. Their directories
  must resolve outside the checkout, including through symlinks. Install
  runs no manager client and never enables linger; operators reload an
  existing manager. Drop-ins remain operator-owned.
- **Template only when absent.** `supervisor.yaml` is created only when
  nothing is at the path, and the final move refuses a file that appeared
  meanwhile; an existing file or symlink, even dangling, is never overwritten
  or followed.
- **Install restarts nothing.** It never starts, stops or signals a process
  or touches the control directory; restarting is the operator's step.
- **Test-only loop timing.** The loop honours `RECALL_TEST_LOOP_*` delay,
  reset, poll and log-cap overrides; the start command and autostart entry
  never set them (the loop starts from an empty environment). Not operator settings.

## 16. Sidecar children

The supervisor holds one semantic-search snapshot for its lifetime.
`config.ParseSupervisorConfig` resolves `serve.state_dir` and calls
`config.ReadSemanticSearch` before validating sidecar keys. The reader uses
`<serve.state_dir>/model_config.yaml`; an absent switch or a missing,
unreadable or invalid file counts as on. Serve keeps its separate strict
startup validation. Neither reader writes the file. The
[config rules](../operator/supervisor-config.md#keys) relax only sidecar-key
omission and port distinctness while off; present values remain validated.

With that snapshot off:

- Serve's readiness gate opens immediately, with no sidecar wait or timer.
  Initial, adopted and later serve processes have no `started_degraded` or
  `missing_sidecars` metadata.
- Sidecars are not launched, adopted, probed, checked for port ownership,
  resolved for devices or retried. No `nvidia-smi` or device listing runs.
- Before publishing state or a heartbeat, recorded identity-matched sidecar
  leftovers are stopped through §4's process-group TERM/grace/KILL policy.
  The stop watcher never joins supervision. Gone or reused PIDs are never
  signalled. A cleanup failure aborts startup without replacing prior
  durable state, preserving the identities for another stop or start.
- Fresh sidecar records are `off`, with reason `semantic search is off`,
  zero restarts and no process, failure history, last exit, backoff or device
  data. Heartbeats and normal or orphan stops leave them off. Restart reads
  the running supervisor's recorded state and refuses without a request or
  signal; request consumption also refuses off children. The exact CLI
  refusal is in [operator commands](../reference/operator-commands.md#recall-supervise-cli-only).

Only a new supervisor start reads an edited switch. All launch and device
rules below apply while on; GPU loss never selects off.

The embedder (an embedding server on a GPU) and the chunker (an LLM server on
the CPU or a GPU, per `chunker.device_mode`) are then supervised children
like serve, and the supervisor places both. Operator steps are in
supervisor-operations.md ([Children and start order](../operator/supervisor-operations.md#children-and-start-order),
[Port conflicts](../operator/supervisor-operations.md#port-conflicts)),
[setup.md §5](../operator/setup.md#5-chunking-sidecar-chunker)
and [provisioning-gpu.md, Device rule](../operator/provisioning-gpu.md#device-rule).

- **Start order.** Embedder, chunker, serve; shutdown in reverse, so serve
  drains before the sidecars it calls go away. Both sidecars get their
  loopback host and configured port as explicit arguments.
- **Sidecars never gate serve.** serve's launch waits until both sidecars are
  ready or `readiness_bound` (from the supervisor's start, on the injectable
  clock) expires, or serve is adopted or restarted; it applies only to
  serve's first launch. Rationale: serve's own probes pick a sidecar back up
  with no restart; a chunker outage never affects queries and an embedder
  outage refuses them anyway ([availability.md, Query modes while the query path is down](../operator/availability.md#query-modes-while-the-query-path-is-down)),
  so holding serve would only take status offline. The bound keeps a normal
  cold start from launching serve degraded.
- **Degraded start is recorded.** A serve launched while a sidecar is not
  ready records `started_degraded` and the missing sidecars in start order (§8).
- **Independent restarts.** Each child has its own relaunch policy and
  backoff (§6); a sidecar's exit relaunches only that sidecar; serve is
  never stopped, signalled or relaunched for it, so no request or drain is lost.
- **Port conflicts on sidecar ports.** Before every sidecar launch the
  supervisor reads the listeners on its port (§5). Any listener is a
  conflict: the sidecar is recorded `port_conflict` with the port in its
  reason, nothing is launched, the holder is never signalled, and the check
  repeats under backoff. Only start-time adoption of the recorded,
  identity-matched process takes over a running sidecar; by the time a launch
  is due, a listener is not one the supervisor can vouch for. A port whose
  listeners cannot be read counts as free, and the sidecar's own bind
  decides. serve's port keeps §5's behaviour.

### The embedder's device

Before every embedder launch the supervisor runs `nvidia-smi -L` and picks:
`embedder.device` when set and listed (as `GPU-<uuid>` or `MIG-<uuid>`, hex
case ignored, the listed spelling used); otherwise the first MIG device in
listing order, else the first GPU. The UUID becomes the embedder's
`CUDA_VISIBLE_DEVICES`, the line `embedder: device <uuid> (GPU <i>[, MIG device <j>])`
goes to `supervisor.log`, and the device is recorded in the child state
(§8).

When no device can be used the embedder is `not_started` with one of four
fixed reasons, counts as not ready for serve's readiness wait, and is retried
under backoff like any held-back launch (§6):

| Case | Reason |
|------|--------|
| `embedder.device` is set and a non-empty listing does not name it | `embedder.device is not listed by nvidia-smi -L` |
| The listing names no GPU and no MIG device (including `No devices were found`), whether or not `embedder.device` is set | `nvidia-smi -L lists no GPU or MIG device` |
| `nvidia-smi` is not found, exits non-zero, or does not finish within 10 s | `nvidia-smi -L could not be run` |
| A GPU or MIG line is not in the current format, a MIG line comes before any GPU line, or the output passes 1 MiB | `nvidia-smi -L output is not in the recognised format` |

The reasons name no device or path, since both status surfaces copy them
verbatim; the cause goes to `supervisor.log` only:

| Cause | Log text |
|-------|----------|
| Non-zero exit | `<program> -L: exit status N: first output line "<line>"` (first non-blank stdout line, else stderr, or `: no output`) |
| Unreadable listing | `line N not in the recognised format: "<line>"` or `<program> -L: output longer than <bytes> bytes` |
| Timeout / not found | `<program> -L: no result within 10s` / `<program> -L: ` and the exec error |

A quoted line is made one line and cut at 200 bytes, ending in `...`.

Design rules:

- **Re-evaluated at every launch**, so the embedder follows a repartitioned
  GPU or a moved VM with no config edit or restart.
- **Never a silent move.** The only device source is the listing, narrowed
  by `embedder.device`, with no hard-coded UUID. An unlisted override is
  never replaced and a failed listing never falls back to a guess: the
  pinned device was chosen for a reason, another might belong to another
  program, and the status reason makes the problem visible.
- **Never the CPU.** A resolver that succeeds with no UUID is treated as
  `lists no GPU or MIG device`; the CPU build wedged under chunk-drain load.
  A CPU fallback inside the embedder is caught by the
  [provisioning-gpu.md, GPU proof](../operator/provisioning-gpu.md#gpu-proof).
- **MIG first**, because a MIG-enabled card's parent GPU cannot run CUDA work.
- **Current format only.** `GPU <n>: <name> (UUID: GPU-<uuid>)` lines, each
  followed by its `MIG <profile> Device <n>: (UUID: MIG-<uuid>)` lines; other
  lines are ignored. The legacy `MIG-GPU-<uuid>/<gi>/<ci>` form makes the
  listing unreadable, so the embedder is held back, not run on the parent.
- **Bounded, on the supervisor's PATH.** Looked up on `PATH` at each run
  (under the loop, `/usr/local/bin:/usr/bin:/bin`), no fixed-location
  fallback, bounded at 10 s because it runs on the event loop.
- **Fails closed.** A nil device resolver in the Go API runs no program and
  refuses every embedder launch with `nvidia-smi -L could not be run`;
  `recall supervise run` wires the `nvidia-smi` resolver explicitly.

### The chunker's device

`chunker.device_mode` is `cpu` (default), `dedicated` or `shared`. The
supervisor owns the placement: it appends `--n-gpu-layers` after
`chunker.args` (`0` in `cpu`, `999` in a GPU mode) and always sets the
chunker's `CUDA_VISIBLE_DEVICES` (empty in `cpu`, the chosen UUID
otherwise). That variable hides CUDA devices only, so the supported builds
are llama.cpp's CPU and CUDA builds; the loader refuses `chunker.args`
device flags that could contradict the mode. Rationale: a CUDA build offloads to a visible GPU by
default, so a binary swap could silently move the chunker onto the
embedder's device; with the flag last and the variable always set, the mode
alone decides.

In `cpu` mode no listing is taken. In a GPU mode, before every launch the
supervisor runs `nvidia-smi -L` once (same lookup, bound and parser) and
computes the embedder's pick from it. `shared` takes that pick, or its
reason. `dedicated` fails with the embedder's reason when that pick fails;
otherwise it takes `chunker.device` when listed and not overlapping the
pick, or else the first non-overlapping device (MIG devices in listing
order, then GPUs with no MIG device, never a MIG-enabled GPU whole). Devices
overlap when equal (case ignored) or one is a MIG device of the other.
Placement logs `chunker: device_mode <mode>`, then
`chunker: device <uuid> (GPU <i>[, MIG device <j>])`, and records both (§8).

A chunker that cannot be placed is `not_started`, held back like the embedder
(§6), with the embedder's reasons or one of its own:

| Case (`dedicated`) | Reason |
|------|--------|
| `chunker.device` is set and the listing does not name it | `chunker.device is not listed by nvidia-smi -L` |
| `chunker.device` overlaps the embedder's pick | `chunker.device overlaps the embedder's device` |
| `chunker.device` is unset and every device overlaps the embedder's pick | `nvidia-smi -L lists no GPU or MIG device besides the embedder's` |

Design rules:

- **Never a silent move.** A GPU-mode chunker never runs on the CPU (hiding
  the misconfiguration behind a slower chunker), and a `dedicated` one never
  on the embedder's device (contending for its memory). Sharing is the
  explicit `shared` mode; the loader refuses `chunker.device` equal to
  `embedder.device`.
- **Its own listing**, taken at its own launch, never the embedder's
  recorded device, so placement does not depend on launch order.
- **Co-residence, not turn-taking.** In `shared` mode both run concurrently
  and nothing arbitrates; the fit is set by `--max-batch-tokens` in `embedder.args`
  ([setup.md, measured sizes](../operator/setup.md#5-chunking-sidecar-chunker)).
  Starting the chunker after the embedder's warm-up would not help, since
  the embedder's peak recurs on every input of `--max-batch-tokens` tokens or more.
- **Fails closed**, as for the embedder; a `cpu` chunker never consults the
  resolver.

### Environment model

Every allowlist is built from scratch (§10); the contents are in
[supervisor-config.md, Child environments](../operator/supervisor-config.md#child-environments).
The design rules behind it:

- serve's TEI and LLM endpoints are derived loopback URLs from
  `embedder.port` and `chunker.port`, pointing at this supervisor's sidecars;
  they are not pass-throughs. Serve ignores them while its own switch is off
  ([Semantic search switch](semantic-search.md#semantic-search-switch)).
- The embedder's `HF_ENDPOINT` is a closed loopback URL: it honours no
  offline switch and looks up missing `sentence_*_config.json` files at every
  start, which then fails locally at once, so a start never downloads.
- Each sidecar's library path is only its own `runtime_lib_dir`; the loader
  refuses one directly holding `libcuda.so*` (as CUDA `compat` directories
  do), because a forward-compatibility `libcuda` shadows the host driver's.
- Both sidecars get `HOME`, so the driver's per-user compute cache
  (`~/.nv/ComputeCache`) keeps kernels compiled at the first launch.
- **The model cache is never written**, nor any stub `sentence_*_config.json`:
  a stub's `max_seq_length` would silently cap how much text is embedded.
