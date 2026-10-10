#!/usr/bin/env bash
# Submits recall's untagged suite (go test ./... plus make fmt-check) to the
# remote Docker job scheduler, built from the committed HEAD of this checkout.
#
# Usage:
#   deploy/jobsched/untagged/submit.sh --channel ID [--context-dir DIR] [--jobsched PATH] [--dry-run]
#
#   --channel ID       Slack channel for the completion notice (required).
#   --context-dir DIR  where to build the job context; must not exist yet
#                      (default: <repo>/../recall-jobctx-untagged-<sha>).
#   --jobsched PATH    the scheduler CLI (default: $JOBSCHED, else `jobsched`
#                      on PATH).
#   --dry-run          build the context and print the submit command, but do
#                      not submit.
#
# The context is a self-contained clone of HEAD: full history (the
# host-neutrality test scans every commit message) and no remote. Uncommitted
# changes are NOT included. The job runs with no network; its last output
# line is the verdict, `RECALL-SUITE: PASS <ok>/<packages>` or
# `RECALL-SUITE: FAIL ...` (see run-suite.sh). The scheduler reads the context
# again when the job leaves its queue, so keep DIR until the job has started,
# then remove it.
set -euo pipefail

usage() {
    sed -n '5,14p' "$0" >&2
    exit 2
}

channel=""
ctx=""
jobsched="${JOBSCHED:-jobsched}"
dry_run=0
while [ $# -gt 0 ]; do
    case "$1" in
    --channel) channel="${2:-}"; shift 2 || usage ;;
    --context-dir) ctx="${2:-}"; shift 2 || usage ;;
    --jobsched) jobsched="${2:-}"; shift 2 || usage ;;
    --dry-run) dry_run=1; shift ;;
    *) usage ;;
    esac
done
[ -n "$channel" ] || usage

root="$(git -C "$(dirname "$0")" rev-parse --show-toplevel)"
sha="$(git -C "$root" rev-parse --short=7 HEAD)"
[ -n "$ctx" ] || ctx="$(dirname "$root")/recall-jobctx-untagged-${sha}"
if [ -e "$ctx" ]; then
    echo "submit.sh: $ctx already exists; remove it or pass another --context-dir" >&2
    exit 1
fi
if [ -n "$(git -C "$root" status --porcelain)" ]; then
    echo "submit.sh: warning: uncommitted changes are not part of the job; it tests ${sha}" >&2
fi

git clone --quiet --no-hardlinks "$root" "$ctx"
git -C "$ctx" checkout --quiet --detach "$sha"
git -C "$ctx" remote remove origin
echo "submit.sh: context ${ctx} (HEAD ${sha}); remove it once the job has started" >&2

cmd=("$jobsched" submit
    --context "$ctx"
    --dockerfile deploy/jobsched/untagged/Dockerfile
    --name "recall-untagged-${sha}"
    --channel "$channel"
    --network off
    --memory 16g --cpus 8 --timeout 2h)
if [ "$dry_run" -eq 1 ]; then
    printf '%q ' "${cmd[@]}"
    echo
    exit 0
fi
exec "${cmd[@]}"
