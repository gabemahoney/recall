# recall cgroup regression runner

Runs the checkout's real start command and respawn loop in an Ubuntu 22.04
container with real writable cgroup v2 and `cgroup.kill`. A test-owned
`systemd-run` moves itself into a sibling cgroup before executing its command;
the companion `systemctl` reports a reachable version-249 manager. There is
no real systemd in this image. This proves launch routing and survival after
placement. This does not test real user-manager permissions, background.slice
semantics, argument expansion or scope lifetime.

The manual and substituted desktop Exec cases each verify supervisor-only
recovery, kill the pane cgroup, check the original loop identity and lock
survive outside that subtree, then verify another supervisor relaunch from
the same loop. The absent-manager case checks the warning and expected loss
of the exposed loop after killing its pane. All process/cgroup cleanup is
limited to the fixture's unique subtree. Run this fixture only as the image's
PID 1, never against a host's cgroups.

Build a context from the checkout to test, including **uncommitted bytes**.
Use absolute paths and a fresh context outside the repository. No commit,
installation, real recall instance or sidecar is needed:

```sh
checkout=/absolute/path/to/checkout
ctx=/absolute/path/to/fresh-scratch-context
mkdir -p "$ctx"
cp "$checkout/deploy/jobsched/cgroup/Dockerfile" "$checkout/deploy/jobsched/cgroup/run-cgroup.py" "$checkout/deploy/jobsched/cgroup/fake-recall" "$ctx/"
cp "$checkout/deploy/recall-supervise-start" "$checkout/deploy/recall-supervise-loop" "$checkout/deploy/recall-supervise.desktop" "$ctx/"
git -C "$checkout" rev-parse HEAD > "$ctx/source.txt"
git -C "$checkout" status --short -- deploy/recall-supervise-start deploy/recall-supervise-loop deploy/recall-supervise.desktop >> "$ctx/source.txt"
/absolute/path/to/jobsched submit --context "$ctx" --name recall-cgroup-regression --channel <channel-id> --bot BOT --notify all --network off --cgroups writable --memory 1g --cpus 1 --timeout 10m
```

`BOT` is the submitting bot name the scheduler takes turns by.

Keep the context unchanged until the job has started; the scheduler reads it
again when it leaves the queue. The runner prints the source revision and
SHA-256 of each copied deploy asset, so a dirty worktree is unambiguous.
Repeat with a new context for the baseline and fixed scripts; this runner
must fail on baseline at the post-kill survival assertion, not just because
the new client was never called.

Wait for the returned job ID, repeating only when the command prints
`timeout`, then locate and read both logs:

```sh
/absolute/path/to/jobsched wait --timeout 9m <job-id>
/absolute/path/to/jobsched results <job-id>
cat <job-scheduler jobs dir>/<job-id>/build.log
cat <job-scheduler jobs dir>/<job-id>/run.log
```

The final runner line is `RECALL-CGROUP: PASS` or `RECALL-CGROUP: FAIL`;
FAIL exits nonzero. Build failure, unsupported cgroups, timeout, missing
verdict and a queued job are non-passes. Save each job ID, revision, deploy
hashes, verdict, exit status and log paths in the external run record.
