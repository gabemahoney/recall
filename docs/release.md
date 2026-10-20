# Release procedure

A release is an annotated `vX.Y.Z` tag on a commit of `main` that passed
`make release-validate`. The examples use `v1.0.0`; run every command from
the repo checkout.

## 1. Pick the commit

Update `main` and check it out. The release commit is the commit `main`
points to:

```
git checkout main
git pull --ff-only
git rev-parse HEAD
```

Record the SHA. Every later step uses this exact commit.

## 2. Validate that exact commit

With the supervisor and its sidecars running (see the
[health check](operator/setup.md#health-check)):

```
make release-validate
```

The gate runs under `RELEASE_TEST_TIMEOUT`, provisionally `6h` in the Makefile,
and ends with `release-validate: OK`. The ceiling accommodates the
[Topic phase-drain wait](guides/test-writing-guide.md#topics), message upgrade,
SR-16.2's independent two-hour fixture budget, and the remaining workloads and
cleanup. These waits do not change the foreground freshness targets.
The complete Topic workload has no measured run-time or free-disk guidance
yet; the timeout is a ceiling, not a duration estimate. Reconcile it after a
complete authorized run; a runtime over 60 minutes requires a ceiling at least
1.5 times the measured duration. Scratch is written below `TMPDIR`, or the
system temporary directory when it is unset. Reserve space on that filesystem.
Measurements must cover the complete workload on the GPU embedder and sidecar setup in
[Provisioning](operator/setup.md#provisioning), including its
[shared-GPU limit](operator/setup.md#topic-query-deployment-rule), before
rounded duration, free-disk and timeout sizing can be stated.

Exit code zero is the release gate. A run on any other commit does not count.
If `main` moves before you tag, start again at step 1.

## 3. Tag and push

Create an annotated tag on the validated commit, then push only that tag:

```
git tag -a v1.0.0 -m "recall v1.0.0" <sha>
git push origin v1.0.0
```

## 4. Stop and back up

On every host that runs recall, stop the supervisor before installing.
Migrations are forward-only, and Topics cannot be rebuilt from any source;
take a backup before the new binary first opens the database.

Use the actual [supervised state directory](operator/setup.md#supervised-state-directory)
and follow the [backup rule](operator/setup.md#backup-rule-sr-11). For the
stopped-directory copy below, choose a new backup path outside the state
directory whose parent exists; the backup path itself must not exist.

```
recall supervise stop
state_dir=/absolute/path/to/recall-state
backup_dir=/absolute/path/to/backups/recall-before-v1.0.0
cp -a -- "$state_dir" "$backup_dir"
```

Keep the supervisor stopped and prevent one-shot calls or other writers from
opening this state directory until the backup and install finish. Confirm the
copy succeeded before continuing. Retain the backup and the previous release
tag through the upgrade.

## 5. Install from the tag

On each stopped, backed-up host, fetch the tags, check out the validated tag
(a detached HEAD) and verify its commit matches the SHA recorded in step 1:

```
git fetch --tags
git checkout v1.0.0
git rev-parse HEAD
git rev-parse v1.0.0^{commit}
```

Both SHAs must equal the validated commit. Then install and start the
supervisor so it runs the new binary. Full clones and linked Git worktrees
are supported; prepare the [Go toolchain](operator/setup.md#go-toolchain)
on each host, including its cache if the host will be offline:

```
make install
~/.local/bin/recall-supervise-start
git checkout main
```

`make install` accepts a detached HEAD at the release tag on any host,
whatever commit local `main` is at, so `main` need not be updated first
(see [Checkout state](operator/setup.md#checkout-state)).

An older release tag may need `GOTOOLCHAIN=go1.27.1 make install` in place
of `make install` above; see [Go toolchain](operator/setup.md#go-toolchain).

The supervisor restart does not reach the bots: a bot gets the new
`recall mcp-stdio` bridge only when its MCP client relaunches it, in a new
session or after a bot restart. See [Reinstall](operator/setup.md#reinstall).

## 6. Check the installed version

```
go version -m ~/.local/bin/recall
git rev-parse v1.0.0^{commit}
```

The `build vcs.revision=` line must equal the tag's commit SHA, and
`build vcs.modified=` must be `false`. Then run
`recall status --state-dir "$state_dir"` and confirm the supervisor and all
three children are `running`.

## Restoring the previous release

To return to the previous release, stop the supervisor and every writer,
restore the complete pre-install backup to the same state-directory path,
install the previous annotated release tag, then start and check that version
as above. This loses every write made since the backup. Installing an older
binary against the migrated database does not reverse its migrations.
