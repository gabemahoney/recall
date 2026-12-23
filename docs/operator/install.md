# Install

`make install` builds and installs recall and the supervisor's assets. The
README's install step 2 is the short form; this page is the full contract.

Prerequisites: local Go 1.26.x, git, make and GNU coreutils. `make install`
sets `GOTOOLCHAIN=local` and rejects other Go versions before building; it
does not switch or download toolchains. From a checkout whose HEAD is local
`main`'s commit, or the commit of an annotated `vX.Y.Z` or `vX.Y.Z-rc.N` tag (see
[Checkout state](#checkout-state)), run:

```
make install
```

Install builds `recall` from that commit with Go's embedded VCS stamp and
installs it as `~/.local/bin/recall`. The install directory must be on `PATH`.
To install somewhere else, set `RECALL_INSTALL_BIN_DIR` to a directory you
can write to, as an absolute path outside the checkout:

```
make install RECALL_INSTALL_BIN_DIR="$HOME/bin"
```

Pass an already-expanded path, as above. Install takes the value literally:
make syntax such as `RECALL_INSTALL_BIN_DIR='$(HOME)/bin'` is not expanded,
and is refused because of the `$`.

Install also creates an empty `visibility.yaml` in recall's state directory
when it is safe to (see [Empty `visibility.yaml`](#empty-visibilityyaml)).
It ends by printing the read-back command for the installed binary and the
restart step (see [Reinstall](#reinstall)).

## Supervisor assets

Alongside the binary, install puts in place everything the
[supervisor](supervisor-operations.md) needs:

| File | Installed as |
|------|--------------|
| `recall-supervise-loop`, the respawn loop | `~/.local/bin/recall-supervise-loop` (beside `recall`) |
| `recall-supervise-start`, the start command | `~/.local/bin/recall-supervise-start` (beside `recall`) |
| `recall-supervise.desktop`, recall's autostart entry | `~/.config/autostart/recall-supervise.desktop` |
| `recall-supervise.service`, the systemd user unit | `~/.config/systemd/user/recall-supervise.service`, enabled by `default.target.wants/recall-supervise.service` |
| `supervisor.yaml`, from the template `deploy/supervisor.yaml` | `~/.config/recall/supervisor.yaml`, only when absent |

- The two scripts, the user unit and the autostart entry are each written
  in full to a temporary file beside the destination and renamed over it, like the
  binary. A running respawn loop keeps running the script it started with,
  so installing while the supervisor runs is safe.
- The autostart entry's `Exec` line names the installed start command by its
  absolute path.
- The unit's `ExecStart` names the same installed start command with
  `--service`, which keeps the loop in the service cgroup without a scope.
  The manager restarts a failed loop with `Restart=on-failure` and a 30 s
  delay. A deliberate `recall supervise stop` also cancels a pending service
  restart; it stays stopped until the next start or boot. An already-running
  no-op exits 0 without recovery. The unit requests
  `ManagedOOMPreference=avoid`; systemd may ignore it for user-manager
  cgroups depending on version/configuration and ownership.
  `ExecStop` runs the installed `recall supervise stop` while the unit has
  a main process. Its 240 s timeout covers an explicit unit stop while the
  user manager remains alive. At reboot or logout that stops the manager,
  Ubuntu/Debian's systemd package limits the enclosing `user@<uid>.service`
  stop to 5 s via `user@.service.d/timeout.conf` (`TimeoutStopSec=5`),
  overriding upstream's 120 s. Its `KillMode=mixed` sends SIGTERM to the
  manager, then SIGKILL to everything left in its cgroup at the deadline.
  A cutoff can leave stale stop state and an unfinished serve drain. Next
  start clears the marker and recovers through ordinary identity checks and
  store startup; see [shutdown and recovery](supervisor-operations.md#autostart-after-reboot-without-login).
  A completed no-op start has no main process and
  skips that stop action.
  Install atomically writes its enablement symlink, but calls neither
  `systemctl` nor `loginctl`. It starts nothing. An existing user manager
  needs `systemctl --user daemon-reload` after install; the enablement takes
  effect at its next startup. For boot startup without a login, the operator
  must run `loginctl enable-linger`; see
  [boot autostart](supervisor-operations.md#autostart-after-reboot-without-login).
  The unit and link are installed on hosts without systemd too, as passive
  assets; desktop autostart remains available.
- `supervisor.yaml` is created only when nothing is at the config path. An
  existing file is never overwritten:
  install prints `install: kept the existing <path> (never overwritten)`.
- With `XDG_CONFIG_HOME` set, the autostart entry goes to
  `$XDG_CONFIG_HOME/autostart` and the config to
  `$XDG_CONFIG_HOME/recall/supervisor.yaml`; the unit goes to
  `$XDG_CONFIG_HOME/systemd/user/`. Custom config homes must also be in the
  manager's unit search path (see boot autostart above). To put the autostart
  entry elsewhere, set `RECALL_INSTALL_AUTOSTART_DIR` to an absolute path outside
  the checkout.

## Empty `visibility.yaml`

Install writes one file into recall's
[state directory](setup.md#1-state-directory): an empty `visibility.yaml`,
which means every visibility default. The state directory install acts on is
`RECALL_INSTALL_STATE_DIR`. By default it resolves like recall's own state
directory without the flag: `RECALL_STATE_DIR` when set and non-empty, else
`$XDG_DATA_HOME/recall` when `XDG_DATA_HOME` is set, else
`$HOME/.local/share/recall`. To point install elsewhere, pass an absolute
path:

```
make install RECALL_INSTALL_STATE_DIR="$HOME/recall-state"
```

Install's state directory must be the one the supervised serve uses. If
`supervisor.yaml` sets `serve.state_dir`
([supervised state directory](supervisor-operations.md#supervised-state-directory)),
pass that path as `RECALL_INSTALL_STATE_DIR`; otherwise install creates the
file in a directory serve never reads.

A relative path is refused before anything is written:
`install: refused: state directory is not an absolute path: <dir>`.

Install writes the file only when it is absent and no connector has ever
been configured in that state directory. It never overwrites an existing
`visibility.yaml`:

| State directory | Install prints | `visibility.yaml` |
|---|---|---|
| `visibility.yaml` already present | `install: kept the existing <state>/visibility.yaml (never overwritten)` | Untouched |
| No `visibility.yaml`, and not a connector deployment | `install: created <state>/visibility.yaml (empty: visibility defaults)` | Created empty (the state directory too, when missing) |
| No `visibility.yaml`, in a connector deployment | The warning below, on stderr | Not created |

A connector deployment is a state directory with an instance in
[`connectors.yaml`](connectors.md), enabled or not, or with the enforcement
latch set
([a connector deployment is permanent](connectors.md#a-connector-deployment-is-permanent)).
There a missing `visibility.yaml` is never recreated, so deleting it never
silently turns into an empty file. Install warns instead and goes on:

```
install: warning: <state>/visibility.yaml not created: the state directory is a connector deployment, or install cannot establish that it is not one; non-admin reads stay refused (visibility config missing) until the operator writes the file
```

Until the file exists, every non-admin query, fetch and membership read
(`recall poster conversations`, `recall conversation members`) is refused
with `visibility config missing`; poster reads keep answering. Write
`<state>/visibility.yaml` yourself, at the path the warning names, with the
content your deployment needs. A one-shot CLI command reads it at once; a
running `recall serve` reads it at its next start, so run
`recall supervise restart serve`.

When install cannot establish that the state directory is not a connector
deployment, it treats it as one: same warning, no file. This happens, for
example, with an invalid `connectors.yaml`, with a missing `connectors.yaml`
while the database holds instance data, or with a database that cannot be
read.

Install never creates or migrates recall's database. It reads the latch
read-only: a missing database, or one whose schema predates the latch,
counts as latch unset. With a `visibility.yaml` present, install does not
open the database at all. Opening an existing database read-only may leave
empty `recall.db-wal` and `recall.db-shm` files beside it.

The keys and defaults are in [`visibility.yaml`](visibility.md).

If the step fails on an I/O error (for example, the state directory cannot
be created), it writes nothing, and install stops after the files it has
already replaced and names them:
`install: aborted: visibility.yaml step failed; already replaced: <targets>`.

## Read back the installed commit

```
go version -m ~/.local/bin/recall
```

Among the `build` lines, `vcs.revision` is the commit the binary was built
from: HEAD's commit at install, which is local `main`'s or the release
tag's. `vcs.modified` is `false` for a clean build and `true` when untracked
files were present.

## Checkout state

Install checks the checkout before it writes anything:

| Checkout state | Install |
|---|---|
| HEAD's commit is neither local `main`'s nor an annotated `vX.Y.Z` or `vX.Y.Z-rc.N` tag's | Refuses and changes nothing |
| Tracked files have staged or unstaged changes | Refuses, lists the paths and changes nothing |
| The install directory is inside the checkout | Refuses and changes nothing |
| Only untracked files differ | Proceeds, warns, and the build records `vcs.modified=true` |
| Clean | Records the commit, `vcs.modified=false` |

HEAD's commit is accepted when local `main` points to it or when an
annotated tag points to it: a `git tag -a` tag named exactly
`vMAJOR.MINOR.PATCH` or `vMAJOR.MINOR.PATCH-rc.N`, with no leading zeros
and a positive N. For example, `v0.1.1` and `v0.1.1-rc.1` qualify;
`v0.1.1-rc1`, `v0.1.1-rc.0`, `v0.1.1-rc.01`, `v00.1.1`, other
prereleases and build suffixes do not. The tag must name itself and point
directly at HEAD's commit; a lightweight tag or tag of another tag does
not count. See the [release procedure](../release.md) for final and RC tags.

With the tag, local `main` may be older or missing. HEAD may sit on the
accepted commit under any branch name or detached. Install names `main`
first, then a final tag, then an RC tag; within each tag form it uses
refname order. Once the checkout passes, install names what it accepted:

```
install: checkout at main <commit> (modified=<true|false>)
install: checkout at tag vX.Y.Z <commit> (modified=<true|false>)
install: checkout at tag vX.Y.Z-rc.N <commit> (modified=<true|false>)
```

With local `main` present, a HEAD at any other commit is refused with:

```
install: refused: HEAD <commit> is not main <commit> and no annotated release tag v<MAJOR>.<MINOR>.<PATCH>[-rc.<N>] points at it
```

With no local `main`, a HEAD that no release tag points at is refused with:

```
install: refused: local branch main does not resolve to a commit and no annotated release tag v<MAJOR>.<MINOR>.<PATCH>[-rc.<N>] points at HEAD
```

Gitignored files do not count: they neither refuse, warn nor mark the build
modified. The untracked-files warning reads as below, followed by one path
per line:

```
install: warning: untracked files present; the build will be marked modified (vcs.modified=true):
```

An install directory inside the checkout is refused with:

```
install: refused: install directory is inside the checkout: <dir>
```

The supervisor assets' locations are checked the same way, before anything
is written. Each of these refuses and changes nothing:

| Problem | Refusal |
|---------|---------|
| The autostart directory is relative | `install: refused: autostart directory is not an absolute path: <dir>` |
| The autostart directory is inside the checkout | `install: refused: autostart directory is inside the checkout: <dir>` |
| The config path is relative (check `XDG_CONFIG_HOME` and `HOME`) | `install: refused: supervisor config path is not an absolute path: <path> (check XDG_CONFIG_HOME and HOME)` |
| The config path is inside the checkout | `install: refused: supervisor config is inside the checkout: <path>` |
| The install directory holds a newline, `"`, a backtick, `$`, `\` or `%` | ``install: refused: install directory cannot be quoted in the autostart entry's Exec line (it holds a newline, ", `, $, \ or %): <path>`` |
| A supervisor asset is missing from the checkout | `install: refused: deploy asset missing from the checkout: deploy/<name>` |

## Reinstall

Before requesting a soak or install, complete the release procedure's
[upgrade assessment](../release.md#before-requesting-a-soak-or-install).

For tag pruning and latest-release lookup, see [release step 5](../release.md#5-install-from-the-tag).

Follow the [release procedure](../release.md) to validate and tag the commit,
stop the supervisor, back up the stopped state directory, install from the
tag, start and [check the installed version](../release.md#6-check-the-installed-version)
for the configured semantic-search switch. Release validation before tagging
requires semantic search on; an installed Lexical-Only host uses the linked
health checks. Local `main` need not be updated
to install an annotated release tag. Keep the supervisor and other writers
stopped between the backup and install; the
[backup step](../release.md#4-stop-and-back-up) protects Topics through
forward-only migrations.

The new binary is written in full to a temporary file in the install
directory and renamed over `recall`, so a running process never sees a
partially written binary. Install starts, stops and restarts nothing: a
running supervisor, respawn loop and `recall serve` keep the binary and
scripts they started with. So does each bot's running `recall mcp-stdio`
bridge: a bot runs the new bridge once its MCP client launches it again, in
a new session or after a bot restart.

After install, run `systemctl --user daemon-reload` if a user manager is
running. This reloads the installed unit without starting it. Use the start
command as in
[release step 5](../release.md#5-install-from-the-tag). Install prints this
reminder for the directory it installed to:

```
install: restarted nothing; to run the new version: <dir>/recall supervise stop && <dir>/recall-supervise-start
```

## Temporary install space

Install leaves no binary or build scratch in the checkout. Linked worktrees
and other checkouts with a `.git` file build from a private full source copy
at `<install directory>/.recall.source.XXXXXXXXXX/tree`. Reserve space beside
the destination binary for the whole working tree, including untracked and
ignored files; GNU `cp` uses copy-on-write when the filesystem supports it.

The copy is removed before any installed file is replaced; a cleanup failure
aborts and names the directory. Exit and interruption cleanup also remove
the copy and temporary install files. SIGKILL or a cleanup I/O failure can
leave `.recall.source.*` directories or `.<name>.install.*` files behind.
