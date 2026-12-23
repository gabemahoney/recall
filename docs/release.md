# Release procedure

A release is an annotated `vX.Y.Z` tag on a commit of `main` that passed
`make release-validate`. The examples use `v0.1.0`; substitute the tag being
released throughout the examples. Run every command from the repo checkout.

recall is pre-1.0 and uses `v0.x.y` release tags. Minor releases may break
compatibility until 1.0.

## Before requesting a soak or install

Before requesting release-train approval, a soak or an install, put the upgrade
assessment in the release notes and handoff so approval covers the targets'
actual starting points. Record the proposed tag and validated commit, the
last published stable tag and commit, and each target host's installed
binary path, version and revision evidence. Read build metadata with
`go version -m /absolute/path/to/installed/recall` against the actual binary;
a checkout or previous candidate does not establish what is installed.
If a baseline is unknown, or a modified build is unexplained, stop the
request until the operator supplies evidence that resolves it.

Compare the target commit separately with each installed baseline and the
last published stable release. For each comparison, state:

- schema and configuration changes, including migrations;
- operator-only preparation and verification, outage and destructive effects;
- the stopped-state backup, rollback version, restoration steps and writes
  lost on restoration, following [rollback](#restoring-the-previous-release).

Scope any “no change” claim to its comparison. A previous-candidate delta
is supplementary; it cannot replace either baseline. Keep target-specific
evidence outside the repo, and never include secrets or live configuration
contents in the notes or handoff.

For a Slack install that has not completed the
[Reader bot cutover](operator/setup.md#reader-bot-cutover), identify that
operator-only work in the handoff and use its installation and startup order.
Include its purge effects and restore-based rollback in the assessment. The
operator owns app and token preparation, configuration conversion and admin
verification; request non-secret completion evidence rather than performing
those steps.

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

Pass the full untagged and integration suites on this commit
([Running](guides/test-writing-guide.md#running)), then run the live-host
release gate below.

Run `make release-validate` from a shell whose PID namespace matches the
mounted `/proc`. Check first:

```sh
bash -c 'read -r proc_pid rest < /proc/self/stat; printf "shell PID=%s /proc PID=%s\n" "$$" "$proc_pid"; test "$$" = "$proc_pid"'
```

Both numbers must match and the command must exit zero. Otherwise, use a
shell with a matching `/proc` before continuing. The suite reads
`/proc/<pid>/stat` for the processes it starts; a namespace mismatch makes
serve-readiness checks fail.

With the supervisor and its sidecars running (see the
[health check](operator/setup.md#health-check)):

```
make release-validate
```

The gate runs under `RELEASE_TEST_TIMEOUT`, default `12h` in the Makefile,
and ends with `release-validate: OK`. The ceiling covers the write-lock test’s independent
workload-derived fixture budget ([test-writing-topics.md, Release Topic tests](guides/test-writing-topics.md#release-topic-tests)), which
includes its own 1.5x margin, plus 1.5 times the observed remaining gate work
and additional headroom. The combined reservation is about 10h4m within the
12h ceiling, including the Topic phase-drain wait, message upgrade, other
workloads and cleanup. These waits do not change the foreground freshness
targets.
The complete Topic workload has no successful complete run duration or free-disk
guidance yet; the timeout is a ceiling, not a duration estimate. Reconcile it
after a complete authorized run; a runtime over 60 minutes requires a ceiling
at least 1.5 times the measured duration, while retaining enough time for the
independent fixture and remaining gate work. Scratch is written below `TMPDIR`,
or the system temporary directory when it is unset. Reserve space on that
filesystem.
Measurements must cover the complete workload on the GPU embedder and sidecar setup in
[Provisioning](operator/provisioning.md), including its
[shared-GPU limit](operator/topics-config.md#topic-query-deployment-rule), before
rounded duration, free-disk and timeout sizing can be stated.

Exit code zero is the release gate. A run on any other commit does not count.
If `main` moves before you tag, start again at step 1, unless promoting a
soaked RC as described below.

## 3. Tag and push

Complete the [upgrade assessment](#before-requesting-a-soak-or-install)
before requesting the release approver's release-train go for this version
and commit. Wait for that go, then create an annotated tag on the validated
commit and push only that tag:

```
git tag -a v0.1.0 -m "recall v0.1.0" <sha>
git push origin v0.1.0
```

- When renumbering or deleting published tags, tell existing hosts to prune
  deleted tags as in [step 5](#5-install-from-the-tag).

## 4. Stop and back up

On every host that runs recall, stop the supervisor before installing.
Migrations are forward-only, and Topics cannot be rebuilt from any source;
take a backup before the new binary first opens the database.

Use the actual [supervised state directory](operator/supervisor-operations.md#supervised-state-directory)
and follow the [backup rule](operator/setup.md#backup-rule). For the
stopped-directory copy below, choose a new backup path outside the state
directory whose parent exists; the backup path itself must not exist.

```
recall supervise stop
state_dir=/absolute/path/to/recall-state
backup_dir=/absolute/path/to/backups/recall-before-v0.1.0
cp -a -- "$state_dir" "$backup_dir"
```

Keep the supervisor stopped and prevent one-shot calls or other writers from
opening this state directory until the backup and install finish. Confirm the
copy succeeded before continuing. Retain the backup and the previous release
tag through the upgrade.

## 5. Install from the tag

On each stopped, backed-up host, prune deleted tags and read the latest
release from origin's tags. Hosts other than the soak host install only
final `vX.Y.Z` tags and ignore `-rc.N` tags when selecting the latest
release. Check out the validated tag (a detached HEAD) and verify its
commit matches the SHA recorded in step 1:

```
git fetch --prune --prune-tags origin
git ls-remote --tags --refs origin
git checkout v0.1.0
git rev-parse HEAD
git rev-parse v0.1.0^{commit}
```

Both SHAs must equal the validated commit. Then install and start the
supervisor so it runs the new binary:

```
make install
~/.local/bin/recall-supervise-start
git checkout main
```

`make install` accepts a detached HEAD at the release tag on any host,
whatever commit local `main` is at, so `main` need not be updated first
(see [Checkout state](operator/install.md#checkout-state)).

The supervisor restart does not reach the bots: a bot gets the new
`recall mcp-stdio` bridge only when its MCP client relaunches it, in a new
session or after a bot restart. See [Reinstall](operator/install.md#reinstall).

## 6. Check the installed version

```
go version -m ~/.local/bin/recall
git rev-parse v0.1.0^{commit}
```

The `build vcs.revision=` line must equal the tag's commit SHA, and
`build vcs.modified=` must be `false`. Then run
`recall status --state-dir "$state_dir"`. With semantic search on, confirm
the supervisor and all three children are `running`. With it off, use the
[Lexical-Only CLI/MCP health checks](operator/lexical-only.md#start-and-check-health).

## Release candidates

An RC is an annotated `vX.Y.Z-rc.N` tag on a commit of `main`, where N is
positive with no leading zero. Before tagging, pass the same full untagged
and integration suites required for a release, on the exact commit being
tagged ([Running](guides/test-writing-guide.md#running)). Live-host checks
come from the soak itself.

Cutting and pushing an RC tag needs no release approver go. Push only the
tag, as in step 3:

```
git tag -a v0.1.0-rc.1 -m "recall v0.1.0-rc.1" <sha>
git push origin v0.1.0-rc.1
```

Complete the [upgrade assessment](#before-requesting-a-soak-or-install)
before requesting the release approver's soak go. Wait for that go before
installing on the soak host. Then follow steps 4–6 on that host, substituting
the RC tag throughout and using the operator's cutover sequence when required.
After the soak, check out the RC's recorded commit for final release
validation, even if `main` has advanced. Promote that same commit by tagging
it `vX.Y.Z` after the release-train go above. If the commit changes, cut
and soak a new RC.

## Restoring the previous release

To return to the previous release, stop the supervisor and every writer,
restore the complete pre-install backup to the same state-directory path,
install the previous annotated release tag, then start and check that version
as above. This loses every write made since the backup. Installing an older
binary against the migrated database does not reverse its migrations.
