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

It takes about 35 minutes and ends with `release-validate: OK`. Exit code
zero is the release gate. A run on any other commit does not count. If
`main` moves before you tag, start again at step 1.

## 3. Tag and push

Create an annotated tag on the validated commit, then push only that tag:

```
git tag -a v1.0.0 -m "recall v1.0.0" <sha>
git push origin v1.0.0
```

## 4. Install from the tag

On the release host and on every other host that runs recall, fetch the
tags, check out the tag (a detached HEAD) and install, then restart the
supervisor so it runs the new binary:

```
git fetch --tags
git checkout v1.0.0
make install
recall supervise stop
~/.local/bin/recall-supervise-start
git checkout main
```

`make install` accepts a detached HEAD at the release tag on any host,
whatever commit local `main` is at, so `main` need not be updated first
(see [Checkout state](operator/setup.md#checkout-state)).

The supervisor restart does not reach the bots: a bot gets the new
`recall mcp-stdio` bridge only when its MCP client relaunches it, in a new
session or after a bot restart. See [Reinstall](operator/setup.md#reinstall).

## 5. Check the installed version

```
go version -m ~/.local/bin/recall
git rev-parse v1.0.0^{commit}
```

The `build vcs.revision=` line must equal the tag's commit SHA, and
`build vcs.modified=` must be `false`. Then run `recall status` and confirm
the supervisor and all three children are `running`.
